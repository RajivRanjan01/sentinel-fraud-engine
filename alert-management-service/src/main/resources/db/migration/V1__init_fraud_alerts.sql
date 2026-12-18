create table fraud_alerts (
 id varchar(64) primary key,
 transaction_id varchar(255) not null,
 triggered_rule varchar(64) not null,
 masked_card_number varchar(19) not null,
 risk_score integer not null check (risk_score between 0 and 100),
 status varchar(32) not null,
 payload text not null,
 created_at timestamp with time zone default current_timestamp not null,
 unique(transaction_id,triggered_rule)
);
create index alerts_recent on fraud_alerts(created_at desc);
create table risk_case_audit (
 seq bigint generated always as identity primary key,
 alert_id varchar(64) not null references fraud_alerts(id),
 old_status varchar(32),
 new_status varchar(32) not null,
 actor varchar(32) not null,
 changed_at timestamp with time zone default current_timestamp not null
);
create index audit_history on risk_case_audit(alert_id,seq);
