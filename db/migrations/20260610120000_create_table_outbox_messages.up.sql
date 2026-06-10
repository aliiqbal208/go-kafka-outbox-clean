create table outbox_messages
(
    id           varchar(100) not null,
    topic        varchar(100) not null,
    event_key    varchar(255) not null,
    payload      text         not null,
    status       varchar(20)  not null default 'PENDING',
    created_at   bigint       not null,
    published_at bigint       null,
    primary key (id)
);

create index idx_outbox_messages_status_created_at on outbox_messages (status, created_at);
