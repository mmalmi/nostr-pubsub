use std::fmt;

#[derive(Debug)]
pub enum SimulationError {
    InvalidConfig(String),
    Pubsub(String),
    ActionBudgetExceeded(usize),
}

impl fmt::Display for SimulationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(message) => write!(f, "invalid simulation configuration: {message}"),
            Self::Pubsub(message) => write!(f, "pubsub simulation failed: {message}"),
            Self::ActionBudgetExceeded(budget) => write!(
                f,
                "simulation exceeded its {budget} scheduled-action processing budget"
            ),
        }
    }
}

impl std::error::Error for SimulationError {}
