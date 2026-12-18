package com.ecommerce.product.entity;

import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.OneToMany;
import jakarta.persistence.OrderBy;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.experimental.SuperBuilder;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/**
 * Product catalog entity stored in product_db.products.
 *
 * Notice what does NOT belong here in microservices:
 * - Stock quantity lives in inventory_db (inventory-service) so high-frequency stock locks
 *   never contend with catalog reads.
 *
 * Indexes follow Leftmost Prefix order: Equality (active, category) -> Range/Sort (price).
 */
@Entity
@Table(
        name = "products",
        indexes = {
                @Index(name = "idx_products_category_active", columnList = "category, active"),
                @Index(name = "idx_products_active_category_price", columnList = "active, category, price"),
                @Index(name = "idx_products_name", columnList = "name"),
                @Index(name = "idx_products_price", columnList = "price")
        }
)
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@SuperBuilder
public class ProductEntity extends BaseEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true, length = 64)
    private String productId;

    @Column(nullable = false, length = 140)
    private String name;

    @Column(length = 500)
    private String description;

    @Column(nullable = false, length = 64)
    private String category;

    @Column(nullable = false, precision = 12, scale = 2)
    private BigDecimal price;

    @Column(nullable = false)
    private boolean active;

    // One product -> multiple FileMetaData rows (metadata only; binaries stay on S3/Cloudinary/disk)
    // Always LAZY + batch fetched (default_batch_fetch_size=20) to prevent N+1 on paginated listings
    @OneToMany(mappedBy = "product", cascade = CascadeType.ALL, orphanRemoval = true, fetch = FetchType.LAZY)
    @OrderBy("sortOrder ASC")
    @Builder.Default
    private List<FileMetaData> images = new ArrayList<>();

    public void addImage(FileMetaData meta) {
        images.add(meta);
        meta.setProduct(this);
    }
}
