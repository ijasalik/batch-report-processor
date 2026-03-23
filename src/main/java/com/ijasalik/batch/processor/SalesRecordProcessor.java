package com.ijasalik.batch.processor;

import com.ijasalik.batch.model.SalesRecord;
import com.ijasalik.batch.model.SalesSummary;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;

@Component
@Slf4j
public class SalesRecordProcessor implements ItemProcessor<SalesRecord, SalesSummary> {

    private static final BigDecimal TAX_RATE = new BigDecimal("0.05");

    @Override
    public SalesSummary process(SalesRecord record) throws Exception {
        validate(record);

        BigDecimal grossAmount = record.getUnitPrice()
                .multiply(BigDecimal.valueOf(record.getQuantity()))
                .setScale(2, RoundingMode.HALF_UP);

        BigDecimal taxAmount  = grossAmount.multiply(TAX_RATE).setScale(2, RoundingMode.HALF_UP);
        BigDecimal netAmount  = grossAmount.add(taxAmount);

        log.debug("Processed transaction {} — gross: {}, tax: {}, net: {}",
                record.getTransactionId(), grossAmount, taxAmount, netAmount);

        return SalesSummary.builder()
                .transactionId(record.getTransactionId())
                .productId(record.getProductId())
                .productName(record.getProductName())
                .quantity(record.getQuantity())
                .unitPrice(record.getUnitPrice())
                .grossAmount(grossAmount)
                .taxAmount(taxAmount)
                .netAmount(netAmount)
                .saleDate(LocalDate.parse(record.getSaleDate()))
                .regionCode(record.getRegionCode())
                .agentId(record.getAgentId())
                .build();
    }

    private void validate(SalesRecord record) {
        if (record.getTransactionId() == null || record.getTransactionId().isBlank()) {
            throw new IllegalArgumentException("Transaction ID is missing");
        }
        if (record.getQuantity() == null || record.getQuantity() <= 0) {
            throw new IllegalArgumentException("Invalid quantity for transaction: " + record.getTransactionId());
        }
        if (record.getUnitPrice() == null || record.getUnitPrice().compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("Invalid unit price for transaction: " + record.getTransactionId());
        }
        try {
            LocalDate.parse(record.getSaleDate());
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("Invalid date format for transaction: " + record.getTransactionId());
        }
    }
}
