package com.sentinelpay.alerts;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sentinelpay.common.events.*;
import java.time.Instant;
import java.math.BigDecimal;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import static org.junit.jupiter.api.Assertions.*;

class CasesTest {
    @Test void migrationReplayAndAudit() throws Exception {
        var ds=new DriverManagerDataSource("jdbc:h2:mem:cases;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1");
        Flyway.configure().dataSource(ds).load().migrate();
        var mapper=new ObjectMapper().findAndRegisterModules();
        var service=new Cases(new JdbcTemplate(ds),mapper,event->{},null);
        String mask="****-****-****-1234";
        for(String id:new String[]{"first","retry"}) {
            service.receive(mapper.writeValueAsString(new FraudAlertEvent(id,"tx","c",mask,mask,"a","m",
                BigDecimal.TEN,"USD",RiskRuleType.VELOCITY_SPIKE,70,"burst",0,0,Instant.now(),Instant.now())));
        }
        assertEquals(1,service.list("PENDING_VERIFICATION","1234",0,10).size());
        service.resolve("first","CLEARED",null);
        assertEquals(2,new JdbcTemplate(ds).queryForObject("select count(*) from risk_case_audit",Integer.class));
    }
}
