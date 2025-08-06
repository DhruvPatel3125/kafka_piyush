const {Kafka} = require('kafkajs');

exports.kafka = new Kafka({
    brokers:['192.168.234.205:9092'],
    clientId:'my-app'
})