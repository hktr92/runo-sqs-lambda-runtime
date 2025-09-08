use crate::MessageId;
use crate::headers::MessageHeaders;
use lambda_runtime::Context as LambdaContext;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct Context {
    pub id: MessageId,
    pub headers: MessageHeaders,
    pub lambda_context: Arc<LambdaContext>,
}
