//! Only this authenticated cell exchange carries bytes. The durable public
//! log contains descriptors and the model sees a short staging receipt.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use centaur_codemode_protocol::wire::AttachedFile;
use sqlx::PgPool;

fn env_flag_enabled(key: &str) -> bool {
    !matches!(
        std::env::var(key)
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "" | "0" | "false" | "no" | "off"
    )
}

pub fn compliance_zdr_enclave() -> bool {
    env_flag_enabled("COMPLIANCE_ZDR_ENCLAVE")
}

pub fn claude_preview_allowed(zdr: bool, thread_key: &str) -> bool {
    !zdr || thread_key.starts_with("wf:")
}

pub fn enabled() -> bool {
    [
        "COMPLIANCE_ZDR_ENCLAVE",
        "API_RS_DISABLE_FILES",
        "BRAIN_DISABLE_FILES",
    ]
    .iter()
    .all(|key| !env_flag_enabled(key))
}

/// How a thread's files reach its reader. The execute schema and the prompt
/// both come from this, so they agree.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Delivery {
    Automatic,
    /// Workflows read only the final text of their agent turns.
    Manual,
    Unavailable,
}

impl Delivery {
    pub fn new(thread: &str, as_of: Option<&str>) -> Self {
        if as_of.is_some() || !enabled() {
            Self::Unavailable
        } else if thread.starts_with("wf:") {
            Self::Manual
        } else {
            Self::Automatic
        }
    }
}

pub async fn replace(
    pool: &PgPool,
    thread: &str,
    execution: &str,
    files: Vec<AttachedFile>,
) -> Result<String, sqlx::Error> {
    use std::fmt::Write;
    let mut tx = pool.begin().await?;
    sqlx::query(
        "DELETE FROM nanocode.reply_files
         WHERE thread_key=$1 AND execution_id=$2 AND published_at IS NULL",
    )
    .bind(thread)
    .bind(execution)
    .execute(&mut *tx)
    .await?;
    let mut receipt = String::new();
    for file in files {
        let data = STANDARD
            .decode(file.data_base64)
            .map_err(|_| sqlx::Error::Protocol("invalid reply bytes".into()))?;
        if file.size != data.len() as u64 {
            return Err(sqlx::Error::Protocol("invalid reply size".into()));
        }
        sqlx::query(
            "INSERT INTO nanocode.reply_files
                (file_id,thread_key,execution_id,name,mimetype,alt,size_bytes,sha256,data)
             SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9 FROM nanocode.thread_sessions t
             JOIN nanocode.log_turns l ON l.scope=t.session_id
             WHERE t.thread_key=$2 AND l.request_id=$3 AND l.status='running' AND l.cancel_requested=0
             RETURNING file_id",
        )
        .bind(format!("att_{}", uuid::Uuid::now_v7().simple()))
        .bind(thread)
        .bind(execution)
        .bind(&file.name)
        .bind(&file.mimetype)
        .bind(file.alt)
        .bind(data.len() as i64)
        .bind(file.sha256)
        .bind(data)
        .fetch_one(&mut *tx)
        .await?;
        let _ = write!(
            receipt,
            "\nStaged reply attachment: {} ({}, {} B)",
            file.name, file.mimetype, file.size
        );
    }
    tx.commit().await?;
    Ok(receipt)
}

pub async fn finish(
    pool: &PgPool,
    thread: &str,
    execution: &str,
    success: bool,
) -> Result<(), sqlx::Error> {
    if !success {
        replace(pool, thread, execution, vec![]).await?;
        return Ok(());
    }
    // Publish the bytes and append their public descriptors in one statement.
    // A second notification finds no drafts and preserves the original set.
    sqlx::query(
        "WITH published AS (
        UPDATE nanocode.reply_files SET published_at=now()
        WHERE thread_key=$1 AND execution_id=$2 AND published_at IS NULL
        RETURNING file_id,name,mimetype,size_bytes,alt
    )
    UPDATE nanocode.log_turns l SET metadata=(l.metadata::jsonb || jsonb_build_object(
        'reply_files',(SELECT jsonb_agg(jsonb_strip_nulls(jsonb_build_object(
          'id',file_id,'name',name,'mimetype',mimetype,'size',size_bytes,'alt',alt)) ORDER BY file_id)
          FROM published)))::text
    FROM nanocode.thread_sessions t WHERE t.thread_key=$1 AND t.session_id=l.scope
        AND l.request_id=$2 AND EXISTS (SELECT FROM published)",
    )
    .bind(thread)
    .bind(execution)
    .execute(pool)
    .await?;
    Ok(())
}

/// Publish any drafts these completed turns still have. A host notification
/// can arrive after a later event has already made the result readable.
pub async fn finish_completed(
    pool: &PgPool,
    thread: &str,
    executions: &[String],
) -> Result<(), sqlx::Error> {
    let drafts: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT execution_id FROM nanocode.reply_files
         WHERE thread_key=$1 AND execution_id=ANY($2) AND published_at IS NULL",
    )
    .bind(thread)
    .bind(executions)
    .fetch_all(pool)
    .await?;
    for execution in drafts {
        finish(pool, thread, &execution, true).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::claude_preview_allowed;

    #[test]
    fn claude_preview_allowed_gates_non_workflow_threads_in_zdr_enclave() {
        for thread in [
            "wf:task-1:agent:compliance_document_review:case1",
            "api:magnify-compliance:case:case_1",
            "api:magnify:s:1",
            "slack:C123:1700000000.000100",
        ] {
            assert!(
                claude_preview_allowed(false, thread),
                "non-ZDR should allow {thread}"
            );
        }

        assert!(claude_preview_allowed(
            true,
            "wf:task-1:agent:compliance_document_review:case1"
        ));
        for refused in [
            "api:magnify-compliance:case:case_1",
            "api:magnify:s:1",
            "slack:C123:1700000000.000100",
            "xwf:task-1",
            "",
        ] {
            assert!(
                !claude_preview_allowed(true, refused),
                "ZDR enclave must refuse {refused}"
            );
        }
    }
}
