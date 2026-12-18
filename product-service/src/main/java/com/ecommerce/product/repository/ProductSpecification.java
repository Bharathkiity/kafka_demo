package com.ecommerce.product.repository;

import com.ecommerce.product.entity.ProductEntity;
import jakarta.persistence.criteria.Predicate;
import org.springframework.data.jpa.domain.Specification;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/**
 * Dynamic SQL WHERE clause builder using Spring Data JPA Specification + CriteriaBuilder.
 * Only appends predicates for query parameters the client actually sent.
 */
public final class ProductSpecification {

    private ProductSpecification() {
    }

    public static Specification<ProductEntity> build(
            String keyword,
            String category,
            BigDecimal minPrice,
            BigDecimal maxPrice,
            Boolean active) {

        return (root, query, cb) -> {
            List<Predicate> predicates = new ArrayList<>();

            // 1. Default to active products unless explicitly requested otherwise
            boolean onlyActive = active == null || active;
            predicates.add(cb.equal(root.get("active"), onlyActive));

            // 2. Exact category match (uses idx_products_active_category_price when combined with active)
            if (category != null && !category.isBlank()) {
                predicates.add(cb.equal(cb.lower(root.get("category")), category.trim().toLowerCase()));
            }

            // 3. Price range filter (uses B-Tree index on price)
            if (minPrice != null) {
                predicates.add(cb.greaterThanOrEqualTo(root.get("price"), minPrice));
            }
            if (maxPrice != null) {
                predicates.add(cb.lessThanOrEqualTo(root.get("price"), maxPrice));
            }

            // 4. Keyword search across name or description (Note: leading '%...%' scans text;
            //    for millions of rows in prod, move full-text search to Elasticsearch/MySQL FULLTEXT)
            if (keyword != null && !keyword.isBlank()) {
                String pattern = "%" + keyword.trim().toLowerCase() + "%";
                Predicate nameLike = cb.like(cb.lower(root.get("name")), pattern);
                Predicate descLike = cb.like(cb.lower(root.get("description")), pattern);
                predicates.add(cb.or(nameLike, descLike));
            }

            return cb.and(predicates.toArray(Predicate[]::new));
        };
    }
}
