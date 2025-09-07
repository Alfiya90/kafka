package com.example.kafkaconsumer.entity;

import jakarta.persistence.*;
import lombok.*;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
@Entity
@Table(name = "processed_event")
public class ProcessedEventEntity {
    @Id
    @GeneratedValue (strategy = GenerationType.IDENTITY)
    @Column(name = "id")
    private Long id;

    @Column(name = "massage_id", unique = true, nullable = false)
    private String messageId;

    @Column(name = "user_id", nullable = false)
    private String userId;

}
