/**
 * by HeungMook CHOI
 */
// const express = require('express');
// const router = express.Router();
// const fs = require('fs');
const bodyParser = require('body-parser');
const logger = require('./model/logger');
const wifiDataController = require('./controller/wifi.data.controller');

module.exports = function(options)
{
	const router = options.express.Router();
	//--- 2018/3/13:
	//-- for x-www-form-urlencoded form
	// router.use(bodyParser.urlencoded({ extended: true }));
	// const kafka_producer = options.kafka_producer;
	wifiDataController.kafka_producer = options.kafka_producer;

	logger.log('info', "main-route--------------------->>");

	//--------------------------------------------
	//-------------------------------------------------------------------------
	// wifiDataController.model = options.mysql_pool;

	// define the home page route
	router.get('/', function(req, res) {
			res.send('/');
		});

	//--------------------------------------------
	// GET /autoconf
	// router.get('/autoconf', mainController.indexPassport);

	// GET /EventReceiver
	router.post('/EventReceiver', wifiDataController.postEventReceiverMetroBus);
	//--router.post('/EventReceiver', wifiDataController.postEventReceiver);


	// GET /SensorDevicesReceiver
	router.post('/SensorDevicesReceiver', wifiDataController.postSensorDevicesReceiver);

	//-- TEST ONLY
	// GET /StationLayoutInfo
	// router.get('/StationLayoutInfo', (req, res) => {
	// 	res.send("StationLayoutInfo-----------------------");
	// });
	// router.get('/StationLayoutInfo', wifiDataController.getStationLayoutInfo);
	// router.post('/StatusReport', wifiDataController.postStatusReport);



	router.get('/*', (req, res) => {
		res.send("NOT Defined Method");
	});
	// =====================================
	// START PAGE ==========================
	// =====================================

	return router;
};


