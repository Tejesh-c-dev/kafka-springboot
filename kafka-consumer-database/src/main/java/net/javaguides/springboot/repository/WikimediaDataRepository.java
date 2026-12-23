package net.javaguides.springboot.repository;

import net.javaguides.springboot.entity.WikimediaData;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

public interface WikimediaDataRepository extends JpaRepository<WikimediaData, Long> {
    @Transactional
    @Modifying
    @Query(value = """
            INSERT INTO wikimedia_recentchange (event_id, wiki_event_data)
            VALUES (:eventId, :payload)
            ON DUPLICATE KEY UPDATE event_id = event_id
            """, nativeQuery = true)
    void insertIfAbsent(@Param("eventId") byte[] eventId, @Param("payload") String payload);
}
