package com.ecommerce.product.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.experimental.SuperBuilder;

/**
 * Stores ONLY image metadata in MySQL (never heavy binary image bytes!).
 * Actual image binaries live on Object Storage / CDN (S3, Cloudinary, ImageKit)
 * or local disk in dev, while MySQL keeps fast lookup keys + CDN URLs.
 */
@Entity
@Table(
        name = "product_file_metadata",
        indexes = {
                @Index(name = "idx_file_meta_product_sort", columnList = "product_fk, sort_order")
        }
)
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@SuperBuilder
public class FileMetaData extends BaseEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    // Collision-safe key or Cloudinary public_id / S3 object key (e.g., "LAPTOP-101-8f2a1b.png")
    @Column(nullable = false, unique = true, length = 180)
    private String objectKey;

    @Column(nullable = false, length = 180)
    private String originalFileName;

    @Column(nullable = false, length = 80)
    private String contentType;

    @Column(nullable = false)
    private long sizeBytes;

    // LOCAL (dev disk) | S3 | CLOUDINARY
    @Column(nullable = false, length = 24)
    private String storageProvider;

    // Public URL or API path served to frontend (<img src="...">)
    @Column(nullable = false, length = 500)
    private String imageUrl;

    @Column(name = "sort_order", nullable = false)
    private int sortOrder;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "product_fk", nullable = false)
    private ProductEntity product;
}
