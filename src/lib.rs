use crate::context::Context;
use crate::error::{MessageHandlerError, TaskError, classify_errors};
use crate::headers::MessageHeaders;
use crate::task::MessageHandlerTask;
use aws_lambda_events::sqs::{BatchItemFailure, SqsBatchResponse, SqsEventObj, SqsMessageObj};
use lambda_runtime::{LambdaEvent, run, service_fn};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::future::Future;
use std::sync::Arc;
use tracing::Instrument;

mod context;
mod error;
mod headers;
mod task;

pub type MessageId = String;
pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Result<T> = std::result::Result<T, Error>;

#[tracing::instrument(skip(callback))]
pub async fn run_in_lambda<F, D, R>(callback: &F) -> Result<()>
where
    F: Fn(D, Context) -> R + Send + 'static,
    D: DeserializeOwned,
    R: Future<Output = Result<()>> + Send + 'static,
{
    run(service_fn(|event: LambdaEvent<SqsEventObj<Value>>| {
        batch_handler(event, callback)
    }))
    .await
}

#[tracing::instrument(skip(callback))]
async fn batch_handler<F, D, R>(
    event: LambdaEvent<SqsEventObj<Value>>,
    callback: &F,
) -> Result<SqsBatchResponse>
where
    F: Fn(D, Context) -> R + Send + 'static,
    D: DeserializeOwned,
    R: Future<Output = Result<()>> + Send + 'static,
{
    // Move out of the event without cloning the Lambda context
    let LambdaEvent {
        payload,
        context: lambda_context,
    } = event;

    let shared_ctx = Arc::new(lambda_context);

    let tasks: Vec<_> = payload
        .records
        .into_iter()
        .map(|message| {
            let SqsMessageObj {
                message_id,
                message_attributes,
                body,
                ..
            } = message;

            // Prepare logging representation while still borrowing, then move body later
            let original_body = serde_json::to_string(&body).ok();

            let message_id: String = message_id.unwrap_or_default();
            let context = Context {
                id: message_id.clone(),
                headers: MessageHeaders::from(message_attributes),
                lambda_context: Arc::clone(&shared_ctx),
            };

            let parsed: std::result::Result<D, serde_json::Error> = serde_json::from_value(body);
            if let Err(reason) = parsed.as_ref() {
                return Err(MessageHandlerError::DeserializeError(
                    message_id.clone(),
                    reason.to_string(),
                ));
            }
            let body = parsed.expect("SQS Message Body should have some value.");

            let span = tracing::info_span!(
                "Handling SQS message",
                message_id = %message_id,
                original_body = ?original_body
            );

            // Clone context once for the task; the owned one is kept in the MessageHandlerTask
            let task = tokio::spawn(callback(body, context.clone()).instrument(span));

            Ok(MessageHandlerTask {
                id: message_id,
                context,
                task,
            })
        })
        .collect();

    let mut batch_item_failures = vec![];
    for task in tasks {
        let error = classify_errors(task).await;
        if error.is_ok() {
            continue;
        }

        let error = error.unwrap_err();
        tracing::error!("{}", error);

        batch_item_failures.push(BatchItemFailure {
            item_identifier: match &error {
                TaskError::HandlerFailure(message_id, _) => message_id,
                TaskError::Cancelled(message_id) => message_id,
                TaskError::Panicked(message_id, _) => message_id,
                TaskError::UnableToDeserialize(message_id, _) => message_id,
                TaskError::GenericJoinError(message_id) => message_id,
            }
            .to_owned(),
        });
    }

    Ok(SqsBatchResponse {
        batch_item_failures,
    })
}
