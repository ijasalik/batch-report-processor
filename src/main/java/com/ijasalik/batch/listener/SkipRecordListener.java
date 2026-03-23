package com.ijasalik.batch.listener;

import com.ijasalik.batch.model.SalesRecord;
import com.ijasalik.batch.model.SalesSummary;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.SkipListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class SkipRecordListener implements SkipListener<SalesRecord, SalesSummary> {

    @Override
    public void onSkipInRead(Throwable t) {
        log.warn("Skipped record during READ — cause: {}", t.getMessage());
    }

    @Override
    public void onSkipInProcess(SalesRecord item, Throwable t) {
        log.warn("Skipped record during PROCESS — transactionId: {} | cause: {}",
                item != null ? item.getTransactionId() : "unknown", t.getMessage());
    }

    @Override
    public void onSkipInWrite(SalesSummary item, Throwable t) {
        log.warn("Skipped record during WRITE — transactionId: {} | cause: {}",
                item != null ? item.getTransactionId() : "unknown", t.getMessage());
    }
}
