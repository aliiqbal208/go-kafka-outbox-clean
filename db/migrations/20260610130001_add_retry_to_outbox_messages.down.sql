alter table outbox_messages
    drop column retry_count,
    drop column last_error;
