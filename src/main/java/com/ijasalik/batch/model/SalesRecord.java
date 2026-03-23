package com.ijasalik.batch.model;

import lombok.Data;
import java.math.BigDecimal;

@Data
public class SalesRecord {
    private String transactionId;
    private String productId;
    private String productName;
    private Integer quantity;
    private BigDecimal unitPrice;
    private String saleDate;
    private String regionCode;
    private String agentId;
}
