package com.ecommerce.product.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.Resource;
import org.springframework.core.io.UrlResource;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.UUID;

/**
 * Handles MultipartFile validation and binary storage.
 *
 * Production Architecture Note:
 * - Never store raw image bytes (BLOB) in MySQL!
 * - In local/dev mode, saves binary files under ${app.files.upload-dir} and serves via /api/v1/products/images/{key}.
 * - In production cloud deployments, swap storeBinary() to upload bytes to AWS S3 (S3Client.putObject)
 *   or Cloudinary (cloudinary.uploader().upload) and return the CDN URL — FileMetaData DB logic stays identical!
 */
@Service
@Slf4j
public class ImageStorageService {

    private static final Set<String> ALLOWED_CONTENT_TYPES = Set.of(
            "image/png", "image/jpeg", "image/jpg", "image/webp"
    );

    private final Path uploadRoot;
    private final String storageProvider;
    private final String cdnBaseUrl;

    public ImageStorageService(
            @Value("${app.files.upload-dir:./uploads/products}") String uploadDir,
            @Value("${app.files.storage-provider:LOCAL}") String storageProvider,
            @Value("${app.files.cdn-base-url:}") String cdnBaseUrl) {
        this.uploadRoot = Paths.get(uploadDir).toAbsolutePath().normalize();
        this.storageProvider = storageProvider;
        this.cdnBaseUrl = cdnBaseUrl;
    }

    public record StoredObject(
            String objectKey,
            String originalFileName,
            String contentType,
            long sizeBytes,
            String storageProvider,
            String imageUrl
    ) {
    }

    public StoredObject store(String productId, MultipartFile file) {
        if (file == null || file.isEmpty()) {
            throw new IllegalArgumentException("Image file must not be empty");
        }

        String contentType = file.getContentType();
        if (contentType == null || !ALLOWED_CONTENT_TYPES.contains(contentType.toLowerCase())) {
            throw new IllegalArgumentException("Unsupported image content type: " + contentType
                    + ". Allowed: " + ALLOWED_CONTENT_TYPES);
        }

        String originalName = StringUtils.cleanPath(
                file.getOriginalFilename() != null ? file.getOriginalFilename() : "image.png");
        if (originalName.contains("..")) {
            throw new IllegalArgumentException("Invalid file name containing path traversal: " + originalName);
        }

        String extension = extractExtension(originalName, contentType);
        String safeProduct = productId.replaceAll("[^A-Za-z0-9_-]", "_");
        String objectKey = safeProduct + "-" + UUID.randomUUID().toString().substring(0, 8) + extension;

        try {
            Files.createDirectories(uploadRoot);
            Path destination = uploadRoot.resolve(objectKey).normalize();
            if (!destination.startsWith(uploadRoot)) {
                throw new IllegalArgumentException("Resolved destination escapes upload directory");
            }
            try (InputStream in = file.getInputStream()) {
                Files.copy(in, destination, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to store uploaded image " + objectKey, ex);
        }

        // In production with S3/Cloudinary, this points to https://cdn.example.com/... instead of local API route
        String imageUrl = (cdnBaseUrl != null && !cdnBaseUrl.isBlank())
                ? cdnBaseUrl.replaceAll("/+$", "") + "/" + objectKey
                : "/api/v1/products/images/" + objectKey;

        log.info("Stored product image -> provider={}, objectKey={}, sizeBytes={}, url={}",
                storageProvider, objectKey, file.getSize(), imageUrl);

        return new StoredObject(
                objectKey,
                originalName,
                contentType.toLowerCase(),
                file.getSize(),
                storageProvider,
                imageUrl
        );
    }

    public Resource loadAsResource(String objectKey) {
        if (objectKey == null || objectKey.contains("..") || objectKey.contains("/") || objectKey.contains("\\")) {
            throw new IllegalArgumentException("Invalid image key: " + objectKey);
        }
        try {
            Path target = uploadRoot.resolve(objectKey).normalize();
            Resource resource = new UrlResource(target.toUri());
            if (!resource.exists() || !resource.isReadable()) {
                throw new NoSuchElementException("Image file not found: " + objectKey);
            }
            return resource;
        } catch (MalformedURLException ex) {
            throw new NoSuchElementException("Image file not found: " + objectKey);
        }
    }

    private String extractExtension(String filename, String contentType) {
        int dot = filename.lastIndexOf('.');
        if (dot >= 0 && dot < filename.length() - 1) {
            String ext = filename.substring(dot).toLowerCase();
            if (ext.matches("\\.(png|jpe?g|webp)")) {
                return ext;
            }
        }
        return switch (contentType.toLowerCase()) {
            case "image/png" -> ".png";
            case "image/webp" -> ".webp";
            default -> ".jpg";
        };
    }
}
