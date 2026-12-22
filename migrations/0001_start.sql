create table players (
    game text not null,
    player text not null,
    provider text not null,
    created timestamptz not null default now(),
    last_seen timestamptz not null default now(),
    primary key (game, player)
);

create table bans (
    game text not null,
    player text not null,
    reason text not null default '',
    created timestamptz not null default now(),
    -- null for good
    until timestamptz,
    primary key (game, player)
);

create table matches (
    game text not null,
    id text not null,
    queue text not null,
    started timestamptz not null,
    ended timestamptz not null default now(),
    info jsonb not null,
    result jsonb not null,
    primary key (game, id)
);

create index matches_by_end on matches (game, ended desc);
