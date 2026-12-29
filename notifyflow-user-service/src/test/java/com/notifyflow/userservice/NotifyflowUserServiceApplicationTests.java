
package com.notifyflow.userservice;

import com.notifyflow.userservice.config.IntegrationTestContainers;

import org.junit.jupiter.api.Test;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.springframework.test.annotation.DirtiesContext;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest
class NotifyflowUserServiceApplicationTests
		extends IntegrationTestContainers {

	@Autowired
	private JdbcTemplate jdbcTemplate;

	@Autowired
	private RabbitTemplate rabbitTemplate;

	@Test
	void postgresContainerShouldBeReachable() {

		Integer result = jdbcTemplate.queryForObject(
				"SELECT 1",
				Integer.class
		);

		assertEquals(1, result);
	}

	@Test
	void rabbitMqContainerShouldBeReachable() {

		Boolean connectionOpen = rabbitTemplate.execute(
				channel -> channel.isOpen()
		);

		assertTrue(
				Boolean.TRUE.equals(connectionOpen),
				"RabbitMQ connection should be open"
		);
	}
}
