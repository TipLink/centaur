//! A dispatch is one text-only answer in an API client's native thread.
//! Keep directions off the message endpoint: a missed steer must never execute.
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Compare,
    Swarm,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Dispatch {
    Start {
        mode: Mode,
        client_message_id: String,
        speaker_id: String,
        text: String,
    },
    Steer {
        execution_id: String,
        node_id: String,
        client_message_id: String,
        speaker_id: String,
        text: String,
    },
}

impl Dispatch {
    pub fn valid(&self) -> bool {
        let present = |value: &str| !value.trim().is_empty();
        match self {
            Self::Start {
                client_message_id,
                speaker_id,
                text,
                ..
            } => present(client_message_id) && present(speaker_id) && present(text),
            Self::Steer {
                execution_id,
                node_id,
                client_message_id,
                speaker_id,
                text,
            } => {
                present(execution_id)
                    && present(node_id)
                    && present(client_message_id)
                    && present(speaker_id)
                    && present(text)
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct DispatchRequest {
    pub client_id: String,
    pub request_id: String,
    pub command: Dispatch,
    // Only used to pin the ordinary conversation on the first turn.
    pub system_prompt: Option<String>,
    pub tool_token: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Recipient {
    pub node_id: String,
    pub status: Delivery,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Delivery {
    Admitted,
    NotDelivered,
    DeliveryUnknown,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Receipt {
    Start {
        execution_id: String,
        mode: Mode,
    },
    Steer {
        execution_id: String,
        recipients: Vec<Recipient>,
    },
}
