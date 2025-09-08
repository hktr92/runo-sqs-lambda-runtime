use crate::{Context, MessageId};
use tokio::task::JoinHandle;

pub struct MessageHandlerTask<T> {
    pub id: MessageId,
    pub context: Context,
    pub task: JoinHandle<T>,
}
