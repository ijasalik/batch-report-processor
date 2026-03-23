package com.ijasalik.batch.writer;

import com.ijasalik.batch.model.SalesSummary;
import com.ijasalik.batch.repository.SalesSummaryRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.Chunk;
import org.springframework.batch.item.ItemWriter;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class SalesRecordWriter implements ItemWriter<SalesSummary> {

    private final SalesSummaryRepository repository;

    @Override
    public void write(Chunk<? extends SalesSummary> chunk) {
        log.debug("Writing chunk of {} records", chunk.size());
        repository.saveAll(chunk.getItems());
        log.info("Successfully wrote {} sales summary records", chunk.size());
    }
}
