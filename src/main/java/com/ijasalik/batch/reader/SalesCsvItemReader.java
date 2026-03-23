package com.ijasalik.batch.reader;

import com.ijasalik.batch.model.SalesRecord;
import org.springframework.batch.item.file.FlatFileItemReader;
import org.springframework.batch.item.file.builder.FlatFileItemReaderBuilder;
import org.springframework.batch.item.file.mapping.BeanWrapperFieldSetMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.FileSystemResource;
import org.springframework.stereotype.Component;

@Component
public class SalesCsvItemReader {

    @Value("${batch.input-dir:./data}")
    private String inputDir;

    public FlatFileItemReader<SalesRecord> reader(String filename) {
        String file = filename != null ? filename : inputDir + "/sales_input.csv";

        BeanWrapperFieldSetMapper<SalesRecord> fieldSetMapper = new BeanWrapperFieldSetMapper<>();
        fieldSetMapper.setTargetType(SalesRecord.class);

        return new FlatFileItemReaderBuilder<SalesRecord>()
                .name("salesCsvItemReader")
                .resource(new FileSystemResource(file))
                .linesToSkip(1)                           // skip header row
                .delimited()
                .delimiter(",")
                .names("transactionId", "productId", "productName",
                       "quantity", "unitPrice", "saleDate", "regionCode", "agentId")
                .fieldSetMapper(fieldSetMapper)
                .build();
    }
}
