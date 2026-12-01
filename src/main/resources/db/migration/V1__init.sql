create table notification_delivery (
    id          bigserial primary key,
    event_id    uuid         not null,
    user_id     varchar(64)  not null,
    channel     varchar(16)  not null,
    status      varchar(16)  not null,   -- PENDING | SENT | FAILED | DEAD
    attempts    int          not null default 0,
    last_error  text,
    created_at  timestamptz  not null default now(),
    updated_at  timestamptz  not null default now(),
    constraint uq_delivery_event_channel unique (event_id, channel)
);
create index idx_delivery_user on notification_delivery (user_id);
