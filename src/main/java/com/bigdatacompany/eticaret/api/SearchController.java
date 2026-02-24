package com.bigdatacompany.eticaret.api;

import com.bigdatacompany.eticaret.MessageProducer;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.record.TimestampType;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.sql.Timestamp;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.*;


@RestController
public class SearchController {
    @Autowired
    MessageProducer messageProducer;

    @GetMapping("/search")
    public Map<String, Object> searchIndex(@RequestParam String term) {
        List<String> cities = Arrays.asList("Ankara","Istanbul","Kayseri","Adana","Eskisehir","Trabzon");
        List<String> productNames = Arrays.asList("bebek bezi","telefon","klavye","bilgisayar","televizyon");

        Map<String, Object> response = new HashMap<>();
        try {
            Random random = new Random();
            int i = random.nextInt(cities.size());
            int k = random.nextInt(productNames.size());

            long offset = Timestamp.valueOf("2026-01-01 02:00:00").getTime();
            long end = Timestamp.valueOf("2026-01-01 23:59:00").getTime();
            long diff = end - offset + 1;
            Timestamp rand = new Timestamp(offset + (long)(Math.random() * diff));
            ZoneId zone = ZoneId.of("Europe/Istanbul");
            String searchTime = ZonedDateTime.now(zone).toString();



            response.put("productName", productNames.get(k)); // rastgele ürün
            response.put("searchTime", rand.toString());      // rastgele zaman
            response.put("city", cities.get(i));              // rastgele şehir
            response.put("userid", random.nextInt(1000) + 10);

            ObjectMapper mapper = new ObjectMapper();
            String json = mapper.writeValueAsString(response);
            messageProducer.send(json);
            System.out.println("Kafka'ya gönderilen JSON: " + json);

        } catch (Exception e) {
            e.printStackTrace();
        }

        return response;
    }
}