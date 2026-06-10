create table processed_messages
(
    topic        varchar(100) not null,
    partition    int          not null,
    "offset"     bigint       not null,
    processed_at bigint       not null,
    primary key (topic, partition, "offset")
);
