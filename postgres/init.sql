CREATE TABLE metrics_per_minute (
    minute          TIMESTAMPTZ NOT NULL,
    collection      TEXT        NOT NULL,
    events          BIGINT      NOT NULL,
    avg_lag_seconds DOUBLE PRECISION,
    PRIMARY KEY (minute, collection)
);

CREATE TABLE hashtags_per_minute (
    minute  TIMESTAMPTZ NOT NULL,
    hashtag TEXT        NOT NULL,
    uses    BIGINT      NOT NULL,
    accounts BIGINT    NOT NULL DEFAULT 0,
    PRIMARY KEY (minute, hashtag)
);