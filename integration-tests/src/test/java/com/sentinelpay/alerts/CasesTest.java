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
    static final org.testcontainers.containers.PostgreSQLContainer<?> pg =
        new org.testcontainers.containers.PostgreSQLContainer<>("postgres:16-alpine");
    @org.junit.jupiter.api.BeforeAll static void start() { pg.start(); }
    @org.junit.jupiter.api.AfterAll static void stop() { pg.stop(); }
    @Test void migrationReplayAndAudit() throws Exception {
        var ds=new DriverManagerDataSource(pg.getJdbcUrl(),pg.getUsername(),pg.getPassword());
        Flyway.configure().locations("classpath:db/migration","classpath:db/postgres").dataSource(ds).load().migrate();
        var mapper=new ObjectMapper().findAndRegisterModules();
        var service=new Cases(new JdbcTemplate(ds),mapper,event->{},null);
        String mask="****-****-****-1234";
        var batch = new java.util.ArrayList<String>();
        for(String id:new String[]{"first","retry"}) {
            batch.add(mapper.writeValueAsString(new FraudAlertEvent(id,"tx","c",mask,mask,"a","m",
                BigDecimal.TEN,"USD",RiskRuleType.VELOCITY_SPIKE,70,"burst",0,0,Instant.now(),Instant.now())));
        }
        service.receiveBatch(batch);
        service.receiveBatch(batch);
        assertEquals(1,service.list("PENDING_VERIFICATION","1234",0,10).size());
        service.resolve("first","CLEARED",null);
        assertThrows(org.springframework.dao.DataAccessException.class, () ->
            new JdbcTemplate(ds).update("delete from risk_case_audit"));
        assertEquals(2,new JdbcTemplate(ds).queryForObject("select count(*) from risk_case_audit",Integer.class));
    }
}
