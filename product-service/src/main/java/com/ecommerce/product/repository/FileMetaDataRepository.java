package com.ecommerce.product.repository;

import com.ecommerce.product.entity.FileMetaData;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface FileMetaDataRepository extends JpaRepository<FileMetaData, Long> {

    Optional<FileMetaData> findByObjectKey(String objectKey);

    List<FileMetaData> findByProductProductIdOrderBySortOrderAsc(String productId);
}
