const kafka = require('kafka-node');
const logger = require('./logger');
const config_data = require('../config/config');

//-----------------------------------------------------
//-- 2018/8/28, kafka.Client() connects to zookeeper
const zookeeper_options = config_data.zookeeper_options;
const zookeeper_server_ip = zookeeper_options.server_ip;
const zookeeper_server_port = zookeeper_options.server_port;
// const client = new kafka.Client(`${zookeeper_server_ip}:${zookeeper_server_port}`);

//-----------------------------------------------------
//-- 2018/8/28, kafka.KafkaClient() connects to kafka broker directly
const kafka_options = config_data.kafka_options;
const kafka_server_ip = kafka_options.server_ip;
const kafka_server_port = kafka_options.server_port;
const client = new kafka.KafkaClient({kafkaHost: `${kafka_server_ip}:${kafka_server_port}`});

const producer = new kafka.HighLevelProducer(client, {
	// Configuration for when to consider a message as acknowledged, default 1
	requireAcks: 1,
	// The amount of time in milliseconds to wait for all acks before considered, default 100ms
	ackTimeoutMs: 100,
	// Partitioner type (default = 0, random = 1, cyclic = 2, keyed = 3, custom = 4), default 2
	partitionerType: 2
});

producer.on('ready', function () {
	// console.log('Producer is ready');
	logger.debug('Kafka Producer is ready');
});

producer.on('error', function (err) {
	// console.log('Producer is in error state');
	// console.log(err);
	logger.debug('Kafka Producer is in error state' + err);
});


exports.kafkaProducer = producer;
