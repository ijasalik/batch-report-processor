package com.ijasalik.batch.listener;

import com.ijasalik.batch.repository.SalesSummaryRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobExecutionListener;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDate;

@Component
@RequiredArgsConstructor
@Slf4j
public class JobCompletionListener implements JobExecutionListener {

    private final SalesSummaryRepository repository;

    @Override
    public void beforeJob(JobExecution jobExecution) {
        log.info("=== Starting batch job: {} | JobId: {} ===",
                jobExecution.getJobInstance().getJobName(),
                jobExecution.getJobId());
    }

    @Override
    public void afterJob(JobExecution jobExecution) {
        long durationMs = jobExecution.getEndTime() != null && jobExecution.getStartTime() != null
                ? jobExecution.getEndTime().toEpochMilli() - jobExecution.getStartTime().toEpochMilli()
                : 0;

        if (jobExecution.getStatus() == BatchStatus.COMPLETED) {
            LocalDate today = LocalDate.now();
            long recordsProcessed = repository.countBySaleDate(today);
            BigDecimal totalRevenue = repository.sumNetAmountByDate(today);

            log.info("=== Job COMPLETED ===");
            log.info("Duration     : {} ms", durationMs);
            log.info("Records today: {}", recordsProcessed);
            log.info("Total revenue: {}", totalRevenue);
        } else {
            log.error("=== Job FAILED with status: {} | Duration: {} ms ===",
                    jobExecution.getStatus(), durationMs);
            jobExecution.getAllFailureExceptions()
                    .forEach(ex -> log.error("Failure cause: {}", ex.getMessage()));
        }
    }
}
