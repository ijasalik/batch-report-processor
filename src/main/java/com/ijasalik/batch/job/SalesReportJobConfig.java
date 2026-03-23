package com.ijasalik.batch.job;

import com.ijasalik.batch.listener.JobCompletionListener;
import com.ijasalik.batch.listener.SkipRecordListener;
import com.ijasalik.batch.model.SalesRecord;
import com.ijasalik.batch.model.SalesSummary;
import com.ijasalik.batch.processor.SalesRecordProcessor;
import com.ijasalik.batch.reader.SalesCsvItemReader;
import com.ijasalik.batch.writer.SalesRecordWriter;
import lombok.RequiredArgsConstructor;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;

@Configuration
@RequiredArgsConstructor
public class SalesReportJobConfig {

    private final JobRepository jobRepository;
    private final PlatformTransactionManager transactionManager;
    private final SalesCsvItemReader salesCsvItemReader;
    private final SalesRecordProcessor salesRecordProcessor;
    private final SalesRecordWriter salesRecordWriter;
    private final JobCompletionListener jobCompletionListener;
    private final SkipRecordListener skipRecordListener;

    @Value("${batch.chunk-size:1000}")
    private int chunkSize;

    @Value("${batch.skip-limit:100}")
    private int skipLimit;

    @Value("${batch.retry-limit:3}")
    private int retryLimit;

    @Bean
    public Job salesReportJob() {
        return new JobBuilder("salesReportJob", jobRepository)
                .listener(jobCompletionListener)
                .start(processSalesStep())
                .build();
    }

    @Bean
    public Step processSalesStep() {
        return new StepBuilder("processSalesStep", jobRepository)
                .<SalesRecord, SalesSummary>chunk(chunkSize, transactionManager)
                .reader(salesCsvItemReader.reader(null))
                .processor(salesRecordProcessor)
                .writer(salesRecordWriter)
                .faultTolerant()
                .skipLimit(skipLimit)
                .skip(Exception.class)
                .retryLimit(retryLimit)
                .retry(Exception.class)
                .listener(skipRecordListener)
                .build();
    }
}
