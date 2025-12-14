package com.bigdata.dashboard.utils;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.bigdata.dashboard.entity.AverageData;
import com.bigdata.dashboard.entity.Temperature;
import com.bigdata.dashboard.entity.Humidity;
import com.bigdata.dashboard.repository.AverageDataRepository;
import com.bigdata.dashboard.repository.TemperatureRepository;
import com.bigdata.dashboard.repository.HumidityRepository;

@Service
public class AverageService {

    @Autowired
    private SimpMessagingTemplate template;

    @Autowired
    private AverageDataRepository averageDataRepository;

    @Autowired
    private TemperatureRepository temperatureRepository;

    @Autowired
    private HumidityRepository humidityRepository;

    // Method sends data message in every 15 seconds.
    @Scheduled(fixedRate = 15000)
    public void trigger() {

        Long time = new Date().getTime();
        // use a 5-minute window to compute averages from recent stream rows
        Date date = new Date(time - 5 * 60 * 1000);

        // Try to compute live averages from temperature/humidity tables
        List<Double> temps = new ArrayList<>();
        List<Double> hums = new ArrayList<>();

        try {
            Iterable<Temperature> titer = temperatureRepository.findTemperatureByDate(date);
            titer.forEach(t -> temps.add(t.getValue()));
        } catch (Exception e) {
            System.err.println("Error reading temperatures: " + e.getMessage());
        }

        try {
            Iterable<Humidity> hiter = humidityRepository.findHumidityByDate(date);
            hiter.forEach(h -> hums.add(h.getValue()));
        } catch (Exception e) {
            System.err.println("Error reading humidities: " + e.getMessage());
        }

        double temperature;
        double humidity;

        if (temps.size() > 0) {
            double sum = 0.0;
            for (Double v : temps) sum += v;
            temperature = sum / temps.size();
        } else {
            // fallback to averagedata table
            AverageData data = averageDataRepository.find();
            System.out.println("Fallback averagedata: " + data);
            temperature = data != null ? data.getTemperature() : 20.0;
        }

        if (hums.size() > 0) {
            double sum = 0.0;
            for (Double v : hums) sum += v;
            humidity = sum / hums.size();
        } else {
            // fallback to averagedata table
            AverageData data = averageDataRepository.find();
            humidity = data != null ? data.getHumidity() : 80.0;
        }

        // prepare response
        Response response = new Response();
        response.setHumidity(humidity);
        response.setTemperature(temperature);

        // send to ui
        this.template.convertAndSend("/topic/average", response);
        System.out.println("Published live average -> temp: " + temperature + " hum: " + humidity);
    }

}
