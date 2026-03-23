package com.ijasalik.batch.repository;

import com.ijasalik.batch.model.SalesSummary;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;

@Repository
public interface SalesSummaryRepository extends JpaRepository<SalesSummary, Long> {

    List<SalesSummary> findBySaleDate(LocalDate saleDate);

    List<SalesSummary> findBySaleDateBetween(LocalDate from, LocalDate to);

    @Query("SELECT COALESCE(SUM(s.netAmount), 0) FROM SalesSummary s WHERE s.saleDate = :date")
    BigDecimal sumNetAmountByDate(@Param("date") LocalDate date);

    @Query("SELECT COALESCE(SUM(s.netAmount), 0) FROM SalesSummary s WHERE s.regionCode = :region")
    BigDecimal sumNetAmountByRegion(@Param("region") String region);

    @Query("SELECT COUNT(s) FROM SalesSummary s WHERE s.saleDate = :date")
    long countBySaleDate(@Param("date") LocalDate date);
}
