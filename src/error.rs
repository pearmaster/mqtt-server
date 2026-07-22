use rumqttc::mqttbytes::Error as PacketError;

#[derive(Debug, thiserror::Error)]
pub enum MqttServerError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("MQTT packet codec error: {0}")]
    Packet(#[from] PacketError),
}
