create function reject_audit_change() returns trigger language plpgsql as $$
begin
 raise exception 'Audit history is append only';
end;
$$;
create trigger immutable_history before update or delete or truncate on risk_case_audit
for each statement execute function reject_audit_change();
