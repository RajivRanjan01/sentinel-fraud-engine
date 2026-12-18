package com.sentinelpay.alerts;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinelpay.common.events.FraudAlertEvent;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import static org.springframework.http.HttpStatus.*;
import java.util.*;
import java.math.BigDecimal;

@Service
public class Cases {
    record Change(Map<String,Object> row) {}
    private final JdbcTemplate db;
    private final ObjectMapper json;
    private final ApplicationEventPublisher events;
    private final Otp otp;

    Cases(JdbcTemplate db,ObjectMapper json,ApplicationEventPublisher events,Otp otp) {
        this.db=db;
        this.json=json;
        this.events=events;
        this.otp=otp;
    }

    @Transactional
    @KafkaListener(topics="fraud.alerts",groupId="sentinel-cases")
    public void receive(String line) throws Exception {
        var e=json.readValue(line,FraudAlertEvent.class);
        if (!e.maskedCardNumber().matches("[*]{4}-[*]{4}-[*]{4}-[0-9]{4}")
                || !e.maskedCardNumber().equals(e.cardId())) throw new IllegalArgumentException("Unsafe card");
        int score=Math.min(100,e.triggeredRule().getBaseRiskScore()+
            (e.amount().compareTo(BigDecimal.valueOf(1000))>=0 ? 15 : 0));
        String status=score>=85 ? "AUTO_BLOCKED" : "PENDING_VERIFICATION";
        int inserted=db.update("""
            insert into fraud_alerts(id,transaction_id,triggered_rule,masked_card_number,risk_score,status,payload)
            values(?,?,?,?,?,?,?) on conflict do nothing
            """,e.alertId(),e.transactionId(),e.triggeredRule().name(),e.maskedCardNumber(),score,status,
            json.writeValueAsString(e));
        if (inserted==1) audit(e.alertId(),null,status,"ENGINE");
    }

    private void audit(String id,String from,String to,String actor) {
        db.update("insert into risk_case_audit(alert_id,old_status,new_status,actor) values(?,?,?,?)",
            id,from,to,actor);
        events.publishEvent(new Change(row(id,false)));
    }

    List<Map<String,Object>> list(String status,String mask,int page,int size) {
        if (size<1 || size>100 || page<0) throw new ResponseStatusException(BAD_REQUEST);
        return db.queryForList("""
            select id,transaction_id,triggered_rule,masked_card_number,risk_score,status,created_at
            from fraud_alerts where (?='' or status=?) and
            (?='' or masked_card_number=? or right(masked_card_number,4)=?)
            order by created_at desc,id limit ? offset ?
            """,status,status,mask,mask,mask,size,(long)page*size);
    }

    private Map<String,Object> row(String id,boolean lock) {
        return db.queryForList("select * from fraud_alerts where id=?"+(lock?" for update":""),id)
            .stream().findFirst().orElseThrow(() -> new ResponseStatusException(NOT_FOUND));
    }

    Object detail(String id) {
        var row=row(id,false);
        row.put("history",db.queryForList("select * from risk_case_audit where alert_id=? order by seq",id));
        return row;
    }

    @Transactional
    public Object resolve(String id,String target,Alerts.Challenge challenge) {
        if (!"CLEARED".equals(target) && !"CONFIRMED_FRAUD".equals(target))
            throw new ResponseStatusException(BAD_REQUEST);
        String old=(String)row(id,true).get("status");
        if (!old.equals("PENDING_VERIFICATION") && !(old.equals("AUTO_BLOCKED") && challenge==null))
            throw new ResponseStatusException(CONFLICT);
        if (challenge!=null) {
            if (challenge.code()==null) return otp.issue(id);
            otp.check(id,challenge.code());
        }
        db.update("update fraud_alerts set status=? where id=?",target,id);
        audit(id,old,target,challenge==null?"ANALYST":"OTP");
        return detail(id);
    }
}
