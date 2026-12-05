#!/usr/bin/env node
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { gzipSync } from 'node:zlib';

const wasmDir = dirname(fileURLToPath(import.meta.url));
const pkgDir = resolve(wasmDir, '..');
const pin = JSON.parse(readFileSync(join(wasmDir, 'secp256k1-pin.json'), 'utf8'));
const verifyOnly = process.argv.includes('--verify');

function sha256(bytes) {
  return createHash('sha256').update(bytes).digest('hex');
}

function findClang() {
  for (const candidate of [
    process.env.CLANG,
    '/opt/homebrew/opt/llvm/bin/clang',
    '/usr/local/opt/llvm/bin/clang',
    'clang',
  ]) {
    if (!candidate) continue;
    try {
      const out = execFileSync(candidate, ['--target=wasm32', '--print-supported-cpus'], { stdio: ['ignore', 'pipe', 'pipe'] });
      if (out.length >= 0) return candidate;
    } catch {
      // try next
    }
  }
  throw new Error('Could not find a clang binary with wasm32 target support');
}

function findWasmLinker() {
  if (process.env.WASM_LD) return { bin: process.env.WASM_LD, flavorWasm: false };
  for (const candidate of ['wasm-ld', '/opt/homebrew/opt/lld/bin/wasm-ld']) {
    try {
      execFileSync(candidate, ['--version'], { stdio: 'ignore' });
      return { bin: candidate, flavorWasm: false };
    } catch {
      // try next
    }
  }
  const rustupToolchains = join(homedir(), '.rustup', 'toolchains');
  if (existsSync(rustupToolchains)) {
    const entries = readdirSync(rustupToolchains).sort((a, b) => {
      if (a.startsWith('stable-')) return -1;
      if (b.startsWith('stable-')) return 1;
      return b.localeCompare(a);
    });
    for (const tc of entries) {
      const binDir = join(rustupToolchains, tc, 'lib', 'rustlib');
      if (!existsSync(binDir)) continue;
      for (const target of readdirSync(binDir)) {
        const lld = join(binDir, target, 'bin', 'rust-lld');
        if (!existsSync(lld)) continue;
        try {
          execFileSync(lld, ['-flavor', 'wasm', '--version'], { stdio: 'ignore' });
          return { bin: lld, flavorWasm: true };
        } catch {
          // try next
        }
      }
    }
  }
  throw new Error('Could not find wasm-ld or working rust-lld -flavor wasm');
}

async function resolveSecp256k1Src(workDir) {
  if (process.env.SECP256K1_SRC) {
    return resolve(process.env.SECP256K1_SRC);
  }
  const cacheDir = join(tmpdir(), 'nostr-pubsub-secp256k1-cache');
  mkdirSync(cacheDir, { recursive: true });
  const archivePath = process.env.SECP256K1_ARCHIVE
    ? resolve(process.env.SECP256K1_ARCHIVE)
    : join(cacheDir, `secp256k1-${pin.commit}.tar.gz`);

  if (!existsSync(archivePath) || sha256(readFileSync(archivePath)) !== pin.tarballSha256) {
    const response = await fetch(pin.tarballUrl);
    if (!response.ok) {
      throw new Error(`Failed to fetch ${pin.tarballUrl}: HTTP ${response.status}`);
    }
    const bytes = new Uint8Array(await response.arrayBuffer());
    const actual = sha256(bytes);
    if (actual !== pin.tarballSha256) {
      throw new Error(`Tarball SHA-256 mismatch: expected ${pin.tarballSha256}, got ${actual}`);
    }
    writeFileSync(archivePath, bytes);
  }

  const archiveBytes = readFileSync(archivePath);
  if (sha256(archiveBytes) !== pin.tarballSha256) {
    throw new Error(`Pinned archive SHA-256 mismatch at ${archivePath}`);
  }
  const extractDir = join(workDir, 'secp');
  mkdirSync(extractDir, { recursive: true });
  execFileSync('tar', ['-xzf', archivePath, '--strip-components=1', '-C', extractDir], { stdio: 'inherit' });
  return extractDir;
}

const workDir = mkdtempSync(join(tmpdir(), 'nostr-verify-wasm-'));
try {
  const secpRoot = await resolveSecp256k1Src(workDir);
  const clang = findClang();
  const linker = findWasmLinker();
  const objPath = join(workDir, 'nostr_verify_wasm.o');
  const outWasm = join(workDir, 'nostr-verify.wasm');

  execFileSync(
    clang,
    [
      '--target=wasm32',
      '-O3',
      '-flto',
      '-mbulk-memory',
      '-ffreestanding',
      '-nostdlib',
      '-fno-ident',
      '-fvisibility=hidden',
      '-Wno-unused-function',
      '-Wno-unused-parameter',
      `-DUSE_FORCE_WIDEMUL_${pin.widemul.toUpperCase()}=1`,
      `-DECMULT_WINDOW_SIZE=${pin.ecmultWindowSize}`,
      '-isystem',
      join(wasmDir, 'freestanding_include'),
      '-I',
      join(secpRoot, 'src'),
      '-I',
      join(secpRoot, 'include'),
      '-c',
      join(wasmDir, 'nostr_verify_wasm.c'),
      '-o',
      objPath,
    ],
    { stdio: 'inherit' },
  );

  execFileSync(
    linker.bin,
    [
      ...(linker.flavorWasm ? ['-flavor', 'wasm'] : []),
      '--no-entry',
      '--lto-O3',
      '--gc-sections',
      '--strip-all',
      '--stack-first',
      '-z',
      'stack-size=65536',
      objPath,
      '-o',
      outWasm,
    ],
    { stdio: 'inherit' },
  );

  const wasmBytes = readFileSync(outWasm);
  const wasmModule = new WebAssembly.Module(wasmBytes);
  const imports = WebAssembly.Module.imports(wasmModule);
  if (imports.length !== 0) {
    throw new Error(`Expected zero WASM imports, got: ${JSON.stringify(imports)}`);
  }
  const exports = new Set(WebAssembly.Module.exports(wasmModule).map((e) => e.name));
  for (const required of [
    'memory',
    'nv_get_max_batch_events',
    'nv_get_msg_slab_bytes',
    'nv_get_max_event_bytes',
    'nv_ptr_id_buf',
    'nv_ptr_pk_buf',
    'nv_ptr_sig_buf',
    'nv_ptr_seed_buf',
    'nv_ptr_msg_buf',
    'nv_ptr_batch_ids',
    'nv_ptr_batch_pks',
    'nv_ptr_batch_sigs',
    'nv_ptr_batch_msg_offs',
    'nv_ptr_batch_msg_lens',
    'nv_ptr_batch_results',
    'nv_verify_single',
    'nv_sha256_init',
    'nv_sha256_update',
    'nv_sha256_verify_single',
    'nv_verify_batch',
  ]) {
    if (!exports.has(required)) {
      throw new Error(`Missing required WASM export: ${required}`);
    }
  }

  const digest = sha256(wasmBytes);
  const gzipBytes = gzipSync(wasmBytes, { level: 9 }).length;
  const committedWasmPath = join(wasmDir, 'nostr-verify.wasm');
  const embeddedTsPath = join(pkgDir, 'src', 'verify-wasm-bytes.ts');

  const b64 = wasmBytes.toString('base64');
  const chunks = [];
  for (let i = 0; i < b64.length; i += 1024) {
    chunks.push(`  '${b64.slice(i, i + 1024)}'`);
  }
  const tsContent = `// Generated by wasm/build.mjs from pinned libsecp256k1 ${pin.tag} (${pin.commit}). Do not edit manually.
export const NOSTR_VERIFY_WASM_SHA256 = '${digest}';
export const NOSTR_VERIFY_WASM_BYTE_LENGTH = ${wasmBytes.length};

const WASM_BASE64 = [
${chunks.join(',\n')}
].join('');

const B64_LUT = new Int8Array(128).fill(-1);
{
  const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
  for (let i = 0; i < alphabet.length; i += 1) {
    B64_LUT[alphabet.charCodeAt(i)] = i;
  }
}

export function decodeNostrVerifyWasmBytes(): Uint8Array {
  const out = new Uint8Array(NOSTR_VERIFY_WASM_BYTE_LENGTH);
  let outPos = 0;
  for (let i = 0; i < WASM_BASE64.length; i += 4) {
    const a = B64_LUT[WASM_BASE64.charCodeAt(i)]!;
    const b = B64_LUT[WASM_BASE64.charCodeAt(i + 1)]!;
    const cCode = WASM_BASE64.charCodeAt(i + 2);
    const dCode = WASM_BASE64.charCodeAt(i + 3);
    const c = cCode === 61 ? 0 : B64_LUT[cCode]!;
    const d = dCode === 61 ? 0 : B64_LUT[dCode]!;
    const triple = (a << 18) | (b << 12) | (c << 6) | d;
    out[outPos++] = (triple >>> 16) & 0xff;
    if (cCode !== 61) out[outPos++] = (triple >>> 8) & 0xff;
    if (dCode !== 61) out[outPos++] = triple & 0xff;
  }
  return out;
}
`;

  if (verifyOnly) {
    const prevWasm = readFileSync(committedWasmPath);
    if (sha256(prevWasm) !== digest) {
      throw new Error(`WASM reproduction mismatch: expected ${sha256(prevWasm)}, built ${digest}`);
    }
    const prevTs = readFileSync(embeddedTsPath, 'utf8');
    if (prevTs !== tsContent) {
      throw new Error(`Generated ${embeddedTsPath} differs from checked-in copy`);
    }
    console.log(`Verified reproducible WASM build: ${wasmBytes.length} B raw (${gzipBytes} B gzip), sha256=${digest}`);
  } else {
    writeFileSync(committedWasmPath, wasmBytes);
    writeFileSync(embeddedTsPath, tsContent);
    console.log(`Built nostr-verify.wasm: ${wasmBytes.length} B raw (${gzipBytes} B gzip), sha256=${digest}`);
  }
} finally {
  rmSync(workDir, { recursive: true, force: true });
}
