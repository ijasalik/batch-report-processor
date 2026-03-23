package com.ijasalik.batch.model;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;

@Entity
@Table(name = "sales_summary")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SalesSummary {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "transaction_id", nullable = false, unique = true)
    private String transactionId;

    @Column(name = "product_id")
    private String productId;

    @Column(name = "product_name")
    private String productName;

    private Integer quantity;

    @Column(name = "unit_price", precision = 10, scale = 2)
    private BigDecimal unitPrice;

    @Column(name = "gross_amount", precision = 12, scale = 2)
    private BigDecimal grossAmount;

    @Column(name = "tax_amount", precision = 12, scale = 2)
    private BigDecimal taxAmount;

    @Column(name = "net_amount", precision = 12, scale = 2)
    private BigDecimal netAmount;

    @Column(name = "sale_date")
    private LocalDate saleDate;

    @Column(name = "region_code")
    private String regionCode;

    @Column(name = "agent_id")
    private String agentId;

    @Column(name = "processed_at")
    private LocalDateTime processedAt;

    @PrePersist
    protected void onProcess() {
        processedAt = LocalDateTime.now();
    }
}
