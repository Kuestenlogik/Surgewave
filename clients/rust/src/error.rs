use std::fmt;

/// The result of what may fail with an [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// What goes wrong.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The broker refused a request.
    Broker {
        /// Why.
        code: ErrorCode,
        /// The broker's words, which it does not always have.
        message: String,
    },
    /// No broker could be reached, or the connection ended before the answer came. A record whose send fails with this
    /// may or may not have been written.
    ConnectionLost(String),
    /// The answer did not come within [`Config::request_timeout`](crate::Config::request_timeout). A record whose send
    /// fails with this may or may not have been written.
    Timeout(String),
    /// The client or producer has been closed.
    Closed,
    /// The bytes of an answer are not what the protocol says they are.
    Protocol(String),
    /// What was asked for cannot be sent.
    Invalid(String),
}

impl Error {
    pub(crate) fn broker(code: ErrorCode, message: impl Into<String>) -> Self {
        Error::Broker { code, message: message.into() }
    }

    /// The broker's code, where it is the broker that refused.
    pub fn code(&self) -> Option<ErrorCode> {
        match self {
            Error::Broker { code, .. } => Some(*code),
            _ => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Broker { code, message } if message.is_empty() => write!(f, "{code}"),
            Error::Broker { code, message } => write!(f, "{code}: {message}"),
            Error::ConnectionLost(why) => write!(f, "connection lost: {why}"),
            Error::Timeout(what) => write!(f, "no answer in time: {what}"),
            Error::Closed => write!(f, "closed"),
            Error::Protocol(what) => write!(f, "not the Surgewave native protocol: {what}"),
            Error::Invalid(what) => write!(f, "{what}"),
        }
    }
}

impl std::error::Error for Error {}

/// A broker's reason to refuse a request.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct ErrorCode(pub u16);

macro_rules! codes {
    ($($name:ident = $code:literal, $text:literal;)*) => {
        impl ErrorCode {
            $(#[doc = concat!("The broker says: ", $text, ".")] pub const $name: ErrorCode = ErrorCode($code);)*
        }

        impl fmt::Display for ErrorCode {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self.0 {
                    $($code => f.write_str($text),)*
                    code => write!(f, "error {code}"),
                }
            }
        }
    };
}

codes! {
    UNKNOWN_ERROR = 1, "unknown error";
    INVALID_REQUEST = 2, "invalid request";
    TOPIC_NOT_FOUND = 3, "topic not found";
    PARTITION_NOT_FOUND = 4, "partition not found";
    NOT_LEADER = 5, "not the leader";
    AUTHENTICATION_FAILED = 6, "authentication failed";
    AUTHORIZATION_FAILED = 7, "authorization failed";
    INVALID_OFFSET = 8, "invalid offset";
    MESSAGE_TOO_LARGE = 9, "message too large";
    GROUP_NOT_FOUND = 10, "group not found";
    REBALANCE_IN_PROGRESS = 11, "rebalance in progress";
    INVALID_SESSION = 12, "invalid session";
    TIMEOUT = 13, "timeout";
    MEMBER_ID_REQUIRED = 14, "member id required";
    UNKNOWN_MEMBER_ID = 15, "unknown member id";
    ILLEGAL_GENERATION = 16, "illegal generation";
    INCONSISTENT_GROUP_PROTOCOL = 17, "inconsistent group protocol";
    GROUP_NOT_EMPTY = 18, "group not empty";
    GROUP_AUTHORIZATION_FAILED = 19, "group authorization failed";
    NOT_COORDINATOR = 20, "not the coordinator";
    COORDINATOR_NOT_AVAILABLE = 21, "coordinator not available";
    INTERNAL_ERROR = 22, "internal error";
    NOT_CONTROLLER = 23, "not the controller";
    INVALID_RECORD = 24, "invalid record";
    NOT_ENOUGH_REPLICAS = 25, "not enough replicas";
    NOT_ENOUGH_REPLICAS_AFTER_APPEND = 26, "not enough replicas after the append";
    INVALID_CONFIG = 50, "invalid config";
}

impl fmt::Debug for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({self})", self.0)
    }
}
