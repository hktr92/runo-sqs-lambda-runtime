use crate::MessageId;
use crate::task::MessageHandlerTask;
use std::any::Any;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum MessageHandlerError {
    #[error("Deserialize error: {1}")]
    DeserializeError(MessageId, String),
}

impl MessageHandlerError {
    pub fn message_id(&self) -> MessageId {
        match self {
            Self::DeserializeError(message_id, _) => message_id.clone(),
        }
    }

    pub fn reason(&self) -> String {
        match self {
            Self::DeserializeError(_, reason) => reason.clone(),
        }
    }
}

#[derive(Debug, Error)]
pub enum TaskError {
    #[error("{0}: handler failure: {1}")]
    HandlerFailure(MessageId, String),
    #[error("{0}: task cancelled")]
    Cancelled(MessageId),
    #[error("{0}: task panicked: {1}")]
    Panicked(MessageId, String),
    #[error("{0}: deserialize error: {1}")]
    UnableToDeserialize(MessageId, String),
    #[error("{0}: GenericJoinError")]
    GenericJoinError(MessageId),
}

pub(crate) async fn classify_errors(
    task: Result<MessageHandlerTask<crate::Result<()>>, MessageHandlerError>,
) -> Result<(), TaskError> {
    match task {
        Ok(MessageHandlerTask {
            id,
            context: _context,
            task,
        }) => match task.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(reason)) => Err(TaskError::HandlerFailure(id, reason.to_string())),
            Err(join_err) => {
                if join_err.is_cancelled() {
                    Err(TaskError::Cancelled(id))
                } else if join_err.is_panic() {
                    let panic_msg = get_panic_message(join_err.into_panic().as_ref())
                        .unwrap_or("Box<dyn Any>")
                        .to_owned();
                    Err(TaskError::Panicked(id, panic_msg))
                } else {
                    Err(TaskError::GenericJoinError(id))
                }
            }
        },
        Err(reason) => Err(TaskError::UnableToDeserialize(
            reason.message_id(),
            reason.reason(),
        )),
    }
}

pub(crate) fn get_panic_message(payload: &(dyn Any + Send)) -> Option<&str> {
    match payload.downcast_ref::<&'static str>() {
        Some(reason) => Some(*reason),
        None => match payload.downcast_ref::<String>() {
            Some(reason) => Some(reason.as_str()),
            None => None,
        },
    }
}
