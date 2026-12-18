package com.sentinelpay.alerts;

import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.web.bind.annotation.*;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;

@SpringBootApplication
@RestController
@RequestMapping("/api/v1/alerts")
public class Alerts {
    public static void main(String[] args) { SpringApplication.run(Alerts.class,args); }

    private final Cases cases;
    private final List<SseEmitter> clients = new CopyOnWriteArrayList<>();

    Alerts(Cases cases) { this.cases = cases; }

    @GetMapping
    List<Map<String,Object>> list(@RequestParam(defaultValue="") String status,
            @RequestParam(defaultValue="") String maskedCardNumber,
            @RequestParam(defaultValue="0") int page, @RequestParam(defaultValue="30") int size) {
        return cases.list(status,maskedCardNumber,page,size);
    }

    @GetMapping("/{id}")
    Object detail(@PathVariable String id) { return cases.detail(id); }

    record Decision(String status) {}
    record Challenge(String code) {}

    @PatchMapping("/{id}/decision")
    Object decide(@PathVariable String id,@RequestBody Decision decision) {
        return cases.resolve(id,decision.status(),null);
    }

    @PostMapping("/{id}/verify-otp")
    Object verify(@PathVariable String id,@RequestBody Challenge challenge) {
        return cases.resolve(id,"CLEARED",challenge);
    }

    @GetMapping("/stream")
    SseEmitter subscribe() {
        var client = new SseEmitter(300000L);
        clients.add(client);
        client.onCompletion(() -> clients.remove(client));
        client.onTimeout(client::complete);
        try { client.send(SseEmitter.event().comment("connected")); }
        catch (Exception e) { clients.remove(client); }
        return client;
    }

    @TransactionalEventListener
    public void broadcast(Cases.Change change) {
        for (var client : clients) {
            try { client.send(change.row()); }
            catch (Exception e) { clients.remove(client); client.complete(); }
        }
    }
}
