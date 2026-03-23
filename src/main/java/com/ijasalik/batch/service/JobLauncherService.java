package com.ijasalik.batch.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.*;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.batch.core.repository.JobExecutionAlreadyRunningException;
import org.springframework.batch.core.repository.JobInstanceAlreadyCompleteException;
import org.springframework.batch.core.repository.JobRestartException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/jobs")
@RequiredArgsConstructor
@Slf4j
public class JobLauncherService {

    private final JobLauncher jobLauncher;
    private final Job salesReportJob;

    @PostMapping("/sales-report")
    public ResponseEntity<Map<String, Object>> triggerSalesReport(
            @RequestBody Map<String, String> params) {

        String inputFile  = params.getOrDefault("inputFile", "data/sales_input.csv");
        String reportDate = params.getOrDefault("reportDate", LocalDateTime.now().toString());

        try {
            JobParameters jobParameters = new JobParametersBuilder()
                    .addString("inputFile",  inputFile)
                    .addString("reportDate", reportDate)
                    .addLong("runAt", System.currentTimeMillis())
                    .toJobParameters();

            JobExecution execution = jobLauncher.run(salesReportJob, jobParameters);
            log.info("Job launched — executionId: {}", execution.getId());

            Map<String, Object> response = new HashMap<>();
            response.put("jobExecutionId", execution.getId());
            response.put("status",         execution.getStatus().toString());
            response.put("startTime",      execution.getStartTime());
            response.put("inputFile",      inputFile);
            return ResponseEntity.accepted().body(response);

        } catch (JobExecutionAlreadyRunningException e) {
            return ResponseEntity.badRequest().body(Map.of("error", "Job is already running"));
        } catch (JobInstanceAlreadyCompleteException e) {
            return ResponseEntity.badRequest().body(Map.of("error", "Job instance already completed. Change parameters to rerun."));
        } catch (JobRestartException | JobParametersInvalidException e) {
            return ResponseEntity.internalServerError().body(Map.of("error", e.getMessage()));
        }
    }

    @GetMapping("/{executionId}/status")
    public ResponseEntity<Map<String, Object>> getJobStatus(@PathVariable Long executionId) {
        Map<String, Object> response = new HashMap<>();
        response.put("executionId", executionId);
        response.put("message", "Query job metadata tables for status details");
        return ResponseEntity.ok(response);
    }
}
