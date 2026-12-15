use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub(crate) const MAX_FILE_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const METADATA_LIMIT: usize = 4096;
pub(crate) const STORE_HEADER: &str = "x-airc-upload-store";
pub(crate) const INCARNATION_HEADER: &str = "x-airc-upload-channel";
pub(crate) const REPLACED: &str = "Channel was deleted or replaced after this upload began";

pub(crate) fn canonical_uuid(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

pub(crate) fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Preparation {
    pub upload: String,
    pub filename: String,
    pub bytes: usize,
    pub sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Reservation {
    pub upload: String,
    pub artifact: String,
    pub store: String,
    pub incarnation: String,
}

impl Reservation {
    pub fn valid(&self) -> bool {
        [&self.upload, &self.artifact, &self.store, &self.incarnation]
            .into_iter()
            .all(|id| canonical_uuid(id))
    }

    pub fn id(&self) -> String {
        format!("{}.{}", self.upload, self.artifact)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Scope {
    pub account: String,
    pub channel: String,
    pub staged: bool,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BeginReply {
    pub reservation: Reservation,
    pub scope: Scope,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Receipt {
    pub reservation: Reservation,
    pub scope: Scope,
    result: ResultKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bytes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    msgid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    staged: Option<bool>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum ResultKind {
    Stored,
    NotStored,
}

#[derive(Debug)]
pub(crate) enum Outcome {
    NotStored,
    Stored {
        id: String,
        bytes: usize,
        sha256: String,
        url: Option<String>,
        msgid: Option<String>,
        staged: Option<bool>,
    },
}

impl Receipt {
    pub fn new(reservation: Reservation, scope: Scope, outcome: Outcome) -> Self {
        match outcome {
            Outcome::Stored {
                id,
                bytes,
                sha256,
                url,
                msgid,
                staged,
            } => Self {
                reservation,
                scope,
                result: ResultKind::Stored,
                id: Some(id),
                bytes: Some(bytes),
                sha256: Some(sha256),
                url,
                msgid,
                staged,
            },
            Outcome::NotStored => Self {
                reservation,
                scope,
                result: ResultKind::NotStored,
                id: None,
                bytes: None,
                sha256: None,
                url: None,
                msgid: None,
                staged: None,
            },
        }
    }

    pub fn into_outcome(self) -> Option<Outcome> {
        match self.result {
            ResultKind::Stored => Some(Outcome::Stored {
                id: self.id?,
                bytes: self.bytes?,
                sha256: self.sha256?,
                url: self.url,
                msgid: self.msgid,
                staged: self.staged,
            }),
            ResultKind::NotStored
                if self.id.is_none()
                    && self.bytes.is_none()
                    && self.sha256.is_none()
                    && self.url.is_none()
                    && self.msgid.is_none()
                    && self.staged.is_none() =>
            {
                Some(Outcome::NotStored)
            }
            ResultKind::NotStored => None,
        }
    }
}
