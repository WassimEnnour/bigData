package com.bigdata.dashboard.controller;

import java.util.List;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import com.bigdata.dashboard.entity.AverageData;
import com.bigdata.dashboard.utils.Response;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import com.bigdata.dashboard.entity.Temperature;
import com.bigdata.dashboard.entity.Humidity;
import com.bigdata.dashboard.repository.AverageDataRepository;
import com.bigdata.dashboard.repository.TemperatureRepository;
import com.bigdata.dashboard.repository.HumidityRepository;

@RestController
@RequestMapping("/api")
public class DataController {

    @Autowired
    private AverageDataRepository averageDataRepository;

    @Autowired
    private TemperatureRepository temperatureRepository;

    @Autowired
    private HumidityRepository humidityRepository;

    @GetMapping("/average")
    public List<Response> getAverage() {
        try {
            // compute live average over last 5 minutes from temperature/humidity tables
            Long time = new Date().getTime();
            Date date = new Date(time - 5 * 60 * 1000);
            List<Double> temps = new ArrayList<>();
            List<Double> hums = new ArrayList<>();
            try {
                temperatureRepository.findTemperatureByDate(date).forEach(t -> temps.add(t.getValue()));
            } catch (Exception ex) {
                System.err.println("Error reading temperatures: " + ex.getMessage());
            }
            try {
                humidityRepository.findHumidityByDate(date).forEach(h -> hums.add(h.getValue()));
            } catch (Exception ex) {
                System.err.println("Error reading humidities: " + ex.getMessage());
            }
            double temperature = 0.0;
            double humidity = 0.0;
            if (!temps.isEmpty()) {
                for (Double v : temps) temperature += v;
                temperature /= temps.size();
            }
            if (!hums.isEmpty()) {
                for (Double v : hums) humidity += v;
                humidity /= hums.size();
            }
            // fallback to averagedata table if no recent stream rows
            if (temps.isEmpty() || hums.isEmpty()) {
                AverageData ad = averageDataRepository.find();
                if (ad != null) {
                    if (temps.isEmpty()) temperature = ad.getTemperature();
                    if (hums.isEmpty()) humidity = ad.getHumidity();
                }
            }
            Response resp = new Response();
            resp.setTemperature(temperature);
            resp.setHumidity(humidity);
            return List.of(resp);
        } catch (Exception e) {
            System.err.println("Error fetching average data: " + e.getMessage());
            e.printStackTrace();
            return List.of();
        }
    }

    @GetMapping("/temperatures")
    public List<Temperature> getTemperatures() {
        try {
            List<Temperature> result = temperatureRepository.findAll();
            return result;
        } catch (Exception e) {
            System.err.println("Error fetching temperature data: " + e.getMessage());
            e.printStackTrace();
            return List.of();
        }
    }

    @GetMapping("/humidities")
    public List<Humidity> getHumidities() {
        try {
            List<Humidity> result = humidityRepository.findAll();
            return result;
        } catch (Exception e) {
            System.err.println("Error fetching humidity data: " + e.getMessage());
            e.printStackTrace();
            return List.of();
        }
    }
}
