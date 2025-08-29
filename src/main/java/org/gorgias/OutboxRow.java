package org.gorgias;

import java.util.UUID;

public record OutboxRow(UUID id, String created_datetime, String type, String data, String destination){
}
