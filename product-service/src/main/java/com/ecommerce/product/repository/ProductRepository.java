package com.ecommerce.product.repository;

import com.ecommerce.product.entity.ProductEntity;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Query;

import java.util.List;
import java.util.Optional;

public interface ProductRepository extends JpaRepository<ProductEntity, Long>, JpaSpecificationExecutor<ProductEntity> {

    Optional<ProductEntity> findByProductIdAndActiveTrue(String productId);

    Page<ProductEntity> findByActiveTrue(Pageable pageable);

    Page<ProductEntity> findByActiveTrueAndCategoryIgnoreCase(String category, Pageable pageable);

    @Query("SELECT DISTINCT p.category FROM ProductEntity p WHERE p.active = true ORDER BY p.category")
    List<String> findDistinctCategories();
}
