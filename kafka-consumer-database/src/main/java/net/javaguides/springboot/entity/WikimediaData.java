package net.javaguides.springboot.entity;

import javax.persistence.*;

@Entity
@Table(name = "wikimedia_recentchange")
public class WikimediaData {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    // Nullable only for unresolved historical rows. The migration owns the unique index.
    @Column(name = "event_id", length = 255)
    private byte[] eventId;

    @Lob
    @Column(name = "wiki_event_data")
    private String wikiEventData;

    public byte[] getEventId() {
        return eventId == null ? null : eventId.clone();
    }

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getWikiEventData() {
        return wikiEventData;
    }

    public void setWikiEventData(String wikiEventData) {
        this.wikiEventData = wikiEventData;
    }
}
