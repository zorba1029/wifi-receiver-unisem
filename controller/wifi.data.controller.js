/**
 * Created by zorba2 on 2016. 3. 15..
 */
const os = require('os');
const moment = require('moment');
const fs = require('fs');
const path = require('path');
const url = require('url');
const config_data = require('../config/config');
const logger = require('../model/logger');
const co = require('co');
// const Rx = require('rxjs/Rx');

//-- POST: /StatusMessage
//-- x-www-form-urlencoded form
exports.postStatusMessage = (req, res) => {
	"use strict";
	logger.log('debug', '-->> POST: postStatusMessage()');
	const reqBody = req.body;
	const id = reqBody.id;
	const pass = reqBody.pass;
	const time = reqBody.time;
	const message = reqBody.message;
	const type = reqBody.type;

	// body = {"id":"0001","time":"1234","message":"startup","type":"info"}
	// logger.log('debug', '-->> body = ' + JSON.stringify(req.body));
	logger.log('debug', '-->> StatusMessage = ' + JSON.stringify({
		id,
		pass,
		time,
		message,
		type
	}));

	if (id && time && type && message) {
		//-- save: <id, time, type, message> tuple/record
		res.json({ status: 'ok' });
	} else {
		//-- Error:
		res.json({ status: 'invalid' });
	}

};

///////////////////////////////////////////////////////////////////////////
//-- POST: /EventReceiver
//-- application/json form
//-- zorba: 2018/8/21,
// 	JSON Format : {
// 		"sensorID": "111",
// 		"events": [{
// 			"MAC": "xxxxxx",
// 			"RSSI": -59,
// 			"events": 1
// 		}]
// 	}
exports.postEventReceiverMetroBus = (req, res) => {
	"use strict";
	logger.log('debug', '-->> POST: getEventReceiver()');
	const reqIP = req.headers['x-forwarded-for'] || req.connection.remoteAddress;
	logger.log('debug', 'req.ip = ' + reqIP);
	//logger.log('debug', '-->> EventReceiver (body) = ' + JSON.stringify(req.body));

	const reqBody = req.body;
	const sensorID = reqBody.SSID;
	// const password = reqBody.password;
	// const time = reqBody.time;
	// const format = reqBody.format;
	const events = reqBody.EVENTS;
	//-- 2018/4/24, ADDED version field for S200 sensor
	const version = reqBody.version;


	logger.log('debug', '  -->> EventReceiver = ' + JSON.stringify({
		sensorID,
		// password,
		// time,
		// format,
		events: events,
		//-- 2018/4/24, ADDED version field
		version,
	}));


	//-- save: <id, pass, devices> tuple/record
	const kafka_producer = exports.kafka_producer;
	const kafka_options = config_data.kafka_options;
	const server_options = config_data.server_options;
	const TOPIC = kafka_options.topic;
	//-- 2018/4/25, adjusted current time: add timezone_delta hours
	const now = Date.now();
	const adjustedNow = moment(now).add(server_options.timezone_delta, 'hours').valueOf();

	// logger.log('debug', '  -->> POST: postEventReceiver() ->         now: ' + now);
	// logger.log('debug', '  -->>                                      now: ' + moment(now).format('YYYY-MM-DD HH:mm:ss'));
	// logger.log('debug', '  -->> POST: postEventReceiver() -> adjustedNow: ' + adjustedNow);
	// logger.log('debug', '  -->>                              adjustedNow: ' + moment(adjustedNow).format('YYYY-MM-DD HH:mm:ss'));
	logger.log('debug', '  -->> : ' + moment(now).format('YYYY-MM-DD HH:mm:ss') + '      -->> ' + moment(adjustedNow).format('YYYY-MM-DD HH:mm:ss')
	            + " kafka options = " + JSON.stringify(kafka_options));
	//-- round-robin re-balancing used
	// # of kafka partitions = 3
	// const partition_count = 3;
	//const part_no = now % partition_count;

	const payloads = [{
		topic: TOPIC,
		messages: JSON.stringify({
			// type: "dev_event",
			sensorID: sensorID,
			datetime: `${adjustedNow}`,
			events: events, //---decodeURIComponent(events),
			//-- 2018/4/24, ADDED version field
			version: version,
		})
	}];
	logger.log('debug', '  -->> POST: payloads[0].messages: ' + payloads[0].messages);

	kafka_producer.send(payloads, (err, data) => {
		if (err) {
			logger.log('debug', '  -->> ACK: postEventReceiver() -> ERROR: kafka_producer.send(), err = ' + JSON.stringify(err));
		} else {
			logger.log('debug', '  -->> ACK: postEventReceiver() -> SUCCESS: kafka_producer.send(), response = '
				+ JSON.stringify(data));
		}
	});


	res.json({ status: 'ok' });
};

///////////////////////////////////////////////////////////////////////////
//-- Original Receiver
exports.postEventReceiver = (req, res) => {
	"use strict";
	logger.log('debug', '-->> POST: getEventReceiver()');
	const reqBody = req.body;
	const sensorID = reqBody.sensorID;
	const password = reqBody.password;
	const time = reqBody.time;
	const format = reqBody.format;
	const events = reqBody.events;
	//-- 2018/4/24, ADDED version field for S200 sensor
	const version = reqBody.version;

	// const reqIP = req.headers['x-forwarded-for'] || req.connection.remoteAddress;
	// logger.log('debug', 'req.ip = ' + reqIP);
	//logger.log('debug', '-->> EventReceiver = ' + JSON.stringify(req.body));
	logger.log('debug', '  -->> EventReceiver = ' + JSON.stringify({
		sensorID,
		password,
		time,
		format,
		events: "---",
		//-- 2018/4/24, ADDED version field
		version,
	}));

	if (sensorID && password) {
		//-- save: <id, pass, devices> tuple/record
		const kafka_producer = exports.kafka_producer;
		const kafka_options = config_data.kafka_options;
		const server_options = config_data.server_options;
		const TOPIC = kafka_options.topic;
		//-- 2018/4/25, adjusted current time: add timezone_delta hours
		const now = Date.now();
		const adjustedNow = moment(now).add(server_options.timezone_delta, 'hours').valueOf();

		// logger.log('debug', '  -->> POST: postEventReceiver() ->         now: ' + now);
		// logger.log('debug', '  -->>                                      now: ' + moment(now).format('YYYY-MM-DD HH:mm:ss'));
		// logger.log('debug', '  -->> POST: postEventReceiver() -> adjustedNow: ' + adjustedNow);
		// logger.log('debug', '  -->>                              adjustedNow: ' + moment(adjustedNow).format('YYYY-MM-DD HH:mm:ss'));
		logger.log('debug', '-->>            : ' + moment(now).format('YYYY-MM-DD HH:mm:ss') + '      -->> ' + moment(adjustedNow).format('YYYY-MM-DD HH:mm:ss'));
		//-- round-robin re-balancing used
		// # of kafka partitions = 3
		// const partition_count = 3;
		//const part_no = now % partition_count;

		const payloads = [{
			topic: TOPIC,
			messages: JSON.stringify({
				type: "dev_event",
				sensorID: sensorID,
				datetime: `${adjustedNow}`,
				events: events, //---decodeURIComponent(events),
				//-- 2018/4/24, ADDED version field
				version: version,
			})
		}];
		logger.log('debug', '  -->> POST: payloads: ' + payloads);

		kafka_producer.send(payloads, function (err, data) {
			if (err) {
				logger.log('debug', '-->> ACK: postEventReceiver() -> ERROR: kafka_producer.send()');
			} else {
				logger.log('debug', '-->> ACK: postEventReceiver() -> SUCCESS: kafka_producer.send(), response = '
									+ JSON.stringify(data));
			}

		});
	}

	res.json({ status: 'ok' });
};

//-- POST: /SensorDevicesReceiver
// ex) devices:wifi,00:00:00:00:00:01%0Awifi,00:00:00:00:00:02
//     ,where %0A : \n
exports.postSensorDevicesReceiver = (req, res) => {
	"use strict";
	logger.log('debug', '-->> POST: postSensorDevicesReceiver()');
	const reqBody = req.body;
	const id = reqBody.id;
	const pass = reqBody.pass;
	const devices = reqBody.devices;

	logger.log('debug', '-->> SensorDevicesReceiver = ' + JSON.stringify(req.body));
	// logger.log('debug', '-->> SensorDevicesReceiver = ' + JSON.stringify({
	// 	id,
	// 	pass,
	// 	devices
	// }));

	const devList = decodeURI(devices).split("\n");
	logger.log('debug', '-->> SensorDevicesReceiver(' + devList.length + ') = ' + JSON.stringify(devList));
	if (id && pass && devices) {
		//-- save: <id, pass, devices> tuple/record
		res.json({ status: 'ok' });
	} else {
		//-- Error:
		res.json({ status: 'invalid' });
	}
};


// exports.postStatusReport = (req, res) => {
// 	"use strict";
// 	logger.log('debug', '-->> POST: postStatusReport()');
// 	const reqBody = req.body;
// 	const id = reqBody.id;
// 	const pass = reqBody.pass;
// 	// const time = reqBody.time;
// 	const wifiEvents = reqBody.wifiEvents;
// 	const wifiDevices = reqBody.wifiDevices;
// 	const version = reqBody.version;
// 	const uptime = reqBody.uptime;
// 	const uniqueWifiEvents = reqBody.uniqueWifiEvents;
//
// 	logger.log('debug', '-->> StatusReport = ' + JSON.stringify(req.body));
// 	// logger.log('debug', '-->> StatusReport = ' + JSON.stringify({
// 	// 	id,
// 	// 	pass,
// 	// 	time,
// 	// 	wifiEvents,
// 	// 	wifiDevices,
// 	// 	version,
// 	// 	uptime,
// 	// 	uniqueWifiEvents
// 	// }));
//
//
// 	if (id && pass && uptime) {
// 		//-- save: <id, pass, devices> tuple/record
// 		let adminPort = 433; //-- or 10000, 22
// 		res.json({
// 			status: 'ok',
// 			Interval: '100',
// 			Rssi: '-100'
// 		});
// 	} else {
// 		//-- Error:
// 		res.json({ status: 'invalid' });
// 	}
// };


//-- Request URL:
//-- /ps/dashboard/getIncidentList?sensorId=sensor1&fromIndex=0&pageSize=20&startDT=1462848180000&endDT=1463452980000
//-- sensorId
//-- fromIndex
//-- pageSize
//-- startDT
//-- endDT
exports.getAttackMapDataLast24Hours = function(req, res) {
	// let uri = url.parse(req.url).pathname;
	console.log("==== Dashboard: Attack Map Data =============");
	logger.log('info', "application::controller::Dashboard::getAttackMapDataLast24Hours() -->> ");

	const reqParams = url.parse(req.url, true).query;
	const sensorId = reqParams.sensorId;

	// logger.log('debug', 'getAttackMapDataLast24Hours():: startDTParam = ' + startDTParam + ', startDate = ' + startDT);
	// logger.log('debug', 'getAttackMapDataLast24Hours():: endDTParam = ' + endDTParam + ', endDate = ' + endDT);

	const mysql = exports.model;

	//------------------------------------------------------------------------
	const getConnection = () => {
		return new Promise((resolve, reject) => {
			mysql.getConnection((err, conn) => {
				if (conn) {
					resolve(conn);
				} else {
					logger.log('error', 'conn is null');

					reject({
						"success": false,
						"total": 0,
						"items" : []
					});
				}
			});
		});
	};

	//------------------------------------------------------------------------
	//-- DEBUG
	// row record array
	// rowCount = 2
	// {"code":"BD","country":"Bangladesh","z":1,"c1":0,"c2":0,"c3":0,"c4":0,"c5":1}
	// {"code":"KR","country":"Korea, Republic of","z":50,"c1":0,"c2":0,"c3":0,"c4":0,"c5":50}
	// for (let i = 0; i < rows.length; i++) {
	// 	logger.log('debug', 'getAttackMapDataLast24Hours():: row = ' + JSON.stringify(rows[i]));
	// }
	const getSelectRecord = (conn) => {
		return new Promise((resolve, reject) => {
			if (conn) {
				const sqlQuery = " SELECT code, country, z,  c1, c2, c3, c4, c5 "
					+ " FROM ( "
					+ "	    SELECT country_tbl.ccode code, country, (c1+c2+c3+c4+c5) as z, c1, c2, c3, c4, c5 "
					+ "     FROM statcountry_tbl "
					+ "     LEFT OUTER JOIN country_tbl ON statcountry_tbl.ccode = country_tbl.ccode "
					+ " ) t1 "
					+ " WHERE z > 0 ";

				const sqlParams = [];
				const queryString = conn.format(sqlQuery, sqlParams);

				conn.query(queryString, (err, rows) => {
					if (err) {
						logger.log('error', err);

						reject({
							"success": false,
							"total": 0,
							"items": []
							// "total": 1,
							// "items" : [{"code":"","country":"","z":0,"c1":0,"c2":0,"c3":0,"c4":0,"c5":0}]
						});
						throw err;
					} else {
						logger.log('debug', 'getAttackMapDataLast24Hours():: queryString = ' + queryString);
						logger.log('debug', 'getAttackMapDataLast24Hours():: rowCount = ' + rows.length);

						let result = {};
						if (rows.length > 0) {
							result= {
								"success": true,
								"total": rows.length,
								"items": rows
							};
						} else {
							//-- 2016/8/30, added
							//-- added an empty record in the case of rowCount == 0, so that we can draw map on the
							//   Dashboard UI
							// "total": 1,
							// 	"items" : [{"code":"","country":"","z":0,"c1":0,"c2":0,"c3":0,"c4":0,"c5":0}]
							result = {
								"success": true,
								"total": 1,
								"items": [{"code": "", "country": "", "z": 0, "c1": 0, "c2": 0, "c3": 0, "c4": 0, "c5": 0}]
							};
						}
						resolve(result);
					}
				});
			} else {
				logger.log('error', 'getAttackMapDataLast24Hours() - conn is null');
				reject({
					"success": false,
					"total": 0,
					"items": []
				});
			}
		});
	};

	//--------------------------------------------------------------------------------
	//--2017/2/3, zorba
	//-- added co/generator facilities to make things simple enough
	co(function *() {
		try {
			let conn = yield getConnection();
			let result = yield getSelectRecord(conn);
			conn.release();

			logger.log('debug', '$$^^--^^$$ - dashboard.getAttackMapDataLast24Hours(): co(function *() -->> : result.total = ' + JSON.stringify(result.total));
			res.json(result);
		} catch (error) {
			logger.log('error', '$$^^--^^$$ - dashboard.getAttackMapDataLast24Hours(): co(function *() -->> : error = ' + JSON.stringify(error));
			res.json(error);
		}
	});
};


///////////////////////////////////////////////////////////////////////////////////////////////////
//-- 2016/5/31
//-- Request URL:
//-- "/ps/dashboard/getIncidentSummary?sensorId=" + 0 ;
//-- sensorId = 0
//-- 2016/7/14, zorba - new getIncidentSummary()
//
// 			mysql> desc statmin_tbl;
// 			+---------+----------+------+-----+---------+-------+
// 			| Field   | Type     | Null | Key | Default | Extra |
// 			+---------+----------+------+-----+---------+-------+
// 			| time    | datetime | NO   | PRI | NULL    |       |
// 			| sensid  | char(16) | NO   |     | S1      |       |
// 			| c1      | int(11)  | NO   |     | 0       |       |
// 			| c2      | int(11)  | NO   |     | 0       |       |
// 			| c3      | int(11)  | NO   |     | 0       |       |
// 			| c4      | int(11)  | NO   |     | 0       |       |
// 			| c5      | int(11)  | NO   |     | 0       |       |
// 			| alert   | int(11)  | NO   |     | 0       |       |
// 			| malware | int(11)  | NO   |     | 0       |       |
// 			| intel   | int(11)  | NO   |     | 0       |       |
// 			| conn    | int(11)  | NO   |     | 0       |       |
// 			| dns     | int(11)  | NO   |     | 0       |       |
// 			| http    | int(11)  | NO   |     | 0       |       |
// 			| files   | int(11)  | NO   |     | 0       |       |
// 			+---------+----------+------+-----+---------+-------+
// 				14 rows in set (0.00 sec)

exports.getIncidentSummary = function(req, res) {
	// let uri = url.parse(req.url).pathname;
	console.log("==== Incident: Incident Summery for last 24 hours =============");
	logger.log('info', "application::controller::dashboard::getIncidentSummary() -->> ");

	const reqParams = url.parse(req.url, true).query;
	const sensorId = reqParams.sensorId;
	const alertId = reqParams.alertId;


	logger.log('debug', 'getIncidentSummary():: sensorId = ' + sensorId + ', alertId = ' + alertId);

	const mysql = exports.model;

	//------------------------------------------------------------------------
	const getConnection = () => {
		return new Promise((resolve, reject) => {
			mysql.getConnection((err, conn) => {
				if (conn) {
					resolve(conn);
				} else {
					logger.log('error', 'conn is null');

					reject({
						"success": false,
						"total": 0,
						"items" : []
					});
				}
			});
		});
	};

	//------------------------------------------------------------------------
	//-- result record
	// row = {"c1":0,"c2":9,"c3":0,"c4":0,"c5":937,"total":1}
	const getSelectRecord = (conn) => {
		return new Promise((resolve, reject) => {
			if (conn) {
				//-- 2016/7/14, modified query so that it gets total incident count
				const sqlQuery = " SELECT "
					+             " ifnull(sum(`c1`),0) as c1, ifnull(sum(`c2`),0) as c2, "
					+             " ifnull(sum(`c3`),0) as c3, ifnull(sum(`c4`),0) as c4, "
					+             " ifnull(sum(`c5`),0) as c5, ifnull(sum(`alert`),0) as total "
					+             "FROM statmin_tbl "
					+             "WHERE time >= DATE_ADD(NOW(), INTERVAL -1 DAY) ";

				const sqlParams = [];
				const queryString = conn.format(sqlQuery, sqlParams);

				conn.query(queryString, (err, rows) => {
					if (err) {
						logger.log('error', err);
						reject({
							"success": false,
							"total": 0,
							"items" : []
						});
						throw err;
					} else {
						logger.log('debug', 'getIncidentSummary():: queryString = ' + queryString);
						logger.log('debug', 'getIncidentSummary():: rowCount = ' + rows.length);

						//>>----------------------------------------
						//-- TEST ONLY
						//-- MUST COMMENT OUT in production
						// let result = Math.floor(Math.random() * 200) + 0;  //-- 0 ~ 9
						// rows[0].total = result;
						//<<-----------------------------------------

						let result = {};
						if (rows.length > 0) {
							result = {
								"success": true,
								"total": rows.length,
								//-- TEST ONLY
								// "total": rows[0].total,
								"items" : rows
							};
						} else {
							result = {
								"success": true,
								"total": 0,
								"items" : []
							};
						}
						resolve(result);
					}
				});
			}  else {
				logger.log('error', 'getIncidentSummary() - conn is null');
				reject({
					"success": false,
					"total": 0,
					"items": []
				});
			}

		});
	};

	//--------------------------------------------------------------------------------
	//--2017/2/3, zorba
	//-- added co/generator facilities to make things simple enough
	co(function *() {
		try {
			let conn = yield getConnection();
			let result = yield getSelectRecord(conn);
			conn.release();

			logger.log('debug', '$$^^--^^$$ - dashboard.getIncidentSummary(): co(function *() -->> : result.total = ' + JSON.stringify(result.total));
			res.json(result);
		} catch (error) {
			logger.log('error', '$$^^--^^$$ - dashboard.getIncidentSummary(): co(function *() -->> : error = ' + JSON.stringify(error));
			res.json(error);
		}
	});
};


///////////////////////////////////////////////////////////////////////////////////////////////////
//-- 2016/5/31
//-- Request URL:
//-- "/ps/dashboard/getMalwareSummary?sensorId=" + 0
//-- sensorId = 0
//-- 2016/7/14, zorba - new getMalwareSummary()
//
exports.getMalwareSummary = function(req, res) {
	// let uri = url.parse(req.url).pathname;
	console.log("==== Malware: get Malware Summary for the last 24 hours =============");
	logger.log('info', "application::controller::dashboard::getMalwareSummary() -->> ");

	const reqParams = url.parse(req.url, true).query;
	const sensorId = reqParams.sensorId;
	const uid = reqParams.uid;

	logger.log('debug', 'getMalwareSummary():: sensorId = ' + sensorId + ', uid = ' + uid);

	const mysql = exports.model;

	//------------------------------------------------------------------------
	const getConnection = () => {
		return new Promise((resolve, reject) => {
			mysql.getConnection((err, conn) => {
				if (conn) {
					resolve(conn);
				} else {
					logger.log('error', 'conn is null');

					reject({
						"success": false,
						"total": 0,
						"rows": [],
						"malwareTotal": 0
					});
				}
			});
		});
	};

	//------------------------------------------------------------------------
	const getRecordCount = (conn) => {
		return new Promise((resolve, reject) => {
			let malwareTotal = 0;

			const sqlQuery = "SELECT count(*) "
					+       " FROM event_tbl "
					+       " WHERE note = 'CQVistaMHR::Match'  "
					+       "     AND ctime >= DATE_ADD(NOW(), INTERVAL -1 DAY) "
				;
			// let sqlParams = [];
			// let queryString = conn.format(sqlQuery, sqlParams);
			logger.log('debug', 'queryString = ' + sqlQuery);

			conn.query(sqlQuery, (err, rows) => {
				if (err) {
					logger.log('error', 'Error: SELECT count(*) FROM event_tbl .. ');

					conn.release();

					reject({
						"success": false,
						"total": 0,
						"items": [],
						"malwareTotal": 0
					});
				} else {
					//-- result:
					//-- rows[0] = {"count(*)":355}
					malwareTotal = rows[0]["count(*)"];
					logger.log('debug', 'getMalwareSummary(): malwareTotal, rows[0] = ' + JSON.stringify(rows[0]));
					logger.log('debug', 'getMalwareSummary(): malwareTotal = ' + malwareTotal);

					resolve(malwareTotal);
				}
			});
		});
	};

	//------------------------------------------------------------------------
	//-- DEBUG
	// a record =
	// rowCount = 10
	// row = {"fmime":"text/plain","cnt":110}
	// row = {"fmime":"text/json","cnt":82}
	// row = {"fmime":"application/pkix-cert","cnt":35}
	// row = {"fmime":"-","cnt":33}
	// row = {"fmime":"image/png","cnt":6}
	// row = {"fmime":"text/html","cnt":3}
	// row = {"fmime":"application/xml","cnt":2}
	// row = {"fmime":"application/x-debian-package","cnt":1}
	// row = {"fmime":"application/x-bzip2","cnt":1}
	// row = {"fmime":"application/soap+xml","cnt":1}
	const getSelectRecord = (conn, totalCount) => {
		return new Promise((resolve, reject) => {
			const sqlQuery = " SELECT fmime, count(fmime) cnt "
				+            " FROM event_tbl "
				+            " WHERE fuid != '-' "
				+            "     AND ctime >= DATE_ADD(NOW(), INTERVAL -1 DAY) "
				+            " GROUP BY fmime "
				+            " ORDER BY cnt DESC "
				+            " LIMIT 10 ";

			const sqlParams = [uid];
			const queryString = conn.format(sqlQuery, sqlParams);

			conn.query(queryString, (err, rows) => {
				if (err) {
					logger.log('error', err);

					conn.release();

					reject({
						"success": false,
						"total": 0,
						"items": [],
						"malwareTotal": 0
					});

				} else {
					logger.log('debug', 'getMalwareSummary():: queryString = ' + queryString);
					logger.log('debug', 'getMalwareSummary():: rowCount = ' + rows.length);

					resolve({
						"success": true,
						"total": rows.length,
						"items": rows,
						"malwareTotal": totalCount
					});
				}
			});
		});
	};

	//--------------------------------------------------------------------------------
	//--2017/2/2, zorba
	//-- added co/generator facilities to make things simple enough
	co(function *() {
		try {
			let conn = yield getConnection();
			let totalCount = yield getRecordCount(conn);
			let result = yield getSelectRecord(conn, totalCount);
			conn.release();

			logger.log('debug', '$$^^--^^$$ - dashboard.getMalwareSummary(): co(function *() -->> : result = ' + JSON.stringify(result));
			res.json(result);
		} catch (error) {
			logger.log('error', '$$^^--^^$$ - dashboard.getMalwareSummary(): co(function *() -->> : error = ' + JSON.stringify(error));
			res.json(error);
		}
	});
};


///////////////////////////////////////////////////////////////////////////////////////////////////
//-- 2017/4/19, zorba
//-- Request URL:
//-- "/ps/dashboard/getMaliciousPEFileSummary?sensorId=" + 0
//-- sensorId = 0
//
exports.getMaliciousPEFileSummary = function(req, res) {
	// let uri = url.parse(req.url).pathname;
	console.log("==== MaliciousPEFile: get Malware Summary for the last 24 hours =============");
	logger.log('info', "application::controller::dashboard::getMaliciousPEFileSummary() -->> ");

	const reqParams = url.parse(req.url, true).query;
	const sensorId = reqParams.sensorId;
	const uid = reqParams.uid;

	logger.log('debug', 'getMaliciousPEFileSummary():: sensorId = ' + sensorId + ', uid = ' + uid);

	const mysql = exports.model;

	//------------------------------------------------------------------------
	const getConnection = () => {
		return new Promise((resolve, reject) => {
			mysql.getConnection((err, conn) => {
				if (conn) {
					resolve(conn);
				} else {
					logger.log('error', 'conn is null');

					reject({
						"success": false,
						"total": 0,
						"rows": [],
						"maliciousPEFileTotal": 0
					});
				}
			});
		});
	};

	//------------------------------------------------------------------------
	const getRecordCount = (conn) => {
		return new Promise((resolve, reject) => {
			let maliciousPETotal = 0;

			const sqlQuery = "SELECT count(*) "
				+       " FROM event_tbl "
				+       " WHERE note = 'MachineLearning::MalignPE'  "
				+       "     AND ctime >= DATE_ADD(NOW(), INTERVAL -1 DAY) "
			;

			logger.log('debug', 'queryString = ' + sqlQuery);

			conn.query(sqlQuery, (err, rows) => {
				if (err) {
					logger.log('error', 'Error: SELECT count(*) FROM event_tbl .. ');

					conn.release();

					reject({
						"success": false,
						"total": 0,
						"items": [],
						"maliciousPEFileTotal": 0
					});
				} else {
					//-- result:
					//-- rows[0] = {"count(*)":355}
					maliciousPETotal = rows[0]["count(*)"];
					logger.log('debug', 'getMaliciousPEFileSummary(): maliciousPEFileTotal, rows[0] = ' + JSON.stringify(rows[0]));
					logger.log('debug', 'getMaliciousPEFileSummary(): maliciousPEFileTotal = ' + maliciousPETotal);

					resolve({
						"success": true,
						"total": rows.length,
						"items": rows,
						"maliciousPEFileTotal": maliciousPETotal
					});
				}
			});
		});
	};

	//--------------------------------------------------------------------------------
	//--2017/4/19, zorba
	//-- added co/generator facilities to make things simple enough
	co(function *() {
		try {
			let conn = yield getConnection();
			let result = yield getRecordCount(conn);
			conn.release();

			logger.log('debug', '$$^^--^^$$ - dashboard.getMaliciousPEFileSummary(): co(function *() -->> : result = ' + JSON.stringify(result));
			res.json(result);
		} catch (error) {
			logger.log('error', '$$^^--^^$$ - dashboard.getMaliciousPEFileSummary(): co(function *() -->> : error = ' + JSON.stringify(error));
			res.json(error);
		}
	});
};


//-- Request URL:
//-- "/ps/dashboard/getIntelligenceSummary?sensorId=" + 0 + "&alertId=" + alertId;
//-- sensorId = 0
//-- alertId
//-- 2016/7/14, zorba - new getMalwareSummary()
//
exports.getIntelligenceSummary = function(req, res) {
	// let uri = url.parse(req.url).pathname;
	console.log("==== Intelligence: get IntelligenceSummary for the last 24 hours =============");
	logger.log('info', "application::controller::dashboard::getIntelligenceSummary() -->> ");

	let reqParams = url.parse(req.url, true).query;
	let sensorId = reqParams.sensorId;
	let alertId = reqParams.alertId;


	logger.log('debug', 'getIntelligenceSummary():: sensorId = ' + sensorId + ', alertId = ' + alertId);

	let mysql = exports.model;

	//------------------------------------------------------------------------
	const getConnection = () => {
		return new Promise((resolve, reject) => {
			mysql.getConnection((err, conn) => {
				if (conn) {
					resolve(conn);
				} else {
					logger.log('error', 'conn is null');

					reject({
						"success": false,
						"total": 0,
						"rows": [],
						"intellTotal": 0
					});
				}
			});
		});
	};

	//------------------------------------------------------------------------
	const getRecordCount = (conn) => {
		return new Promise((resolve, reject) => {
			let intellTotal = 0;

			const sqlQuery = "SELECT count(*) "
					+       " FROM event_tbl "
					+       " WHERE etype = 'I'  "
					+       "     AND ctime >= DATE_ADD(NOW(), INTERVAL -1 DAY) "
				;
			const sqlParams = [];
			const queryString = conn.format(sqlQuery, sqlParams);
			logger.log('debug', 'queryString = ' + queryString);

			conn.query(queryString, (err, rows) => {
				if (err) {
					logger.log('error', 'Error: SELECT count(*) FROM event_tbl .. ');

					conn.release();

					reject({
						"success": false,
						"total": 0,
						"items": [],
						"intellTotal": 0
					});
				} else {
					//-- result:
					//-- rows[0] = {"count(*)":355}
					intellTotal = rows[0]["count(*)"];
					logger.log('debug', 'getIntelligenceSummary(): intellTotal, rows[0] = ' + JSON.stringify(rows[0]));
					logger.log('debug', 'getIntelligenceSummary(): intellTotal = ' + intellTotal);

					resolve(intellTotal);
				}
			});
		});
	};

	//------------------------------------------------------------------------
	const getSelectRecord = (conn, totalCount) => {
		return new Promise((resolve, reject) => {
			const sqlQuery = " SELECT country_tbl.ccode as ccode, count(*) cnt "
				+            " FROM country_tbl "
				+            " LEFT OUTER JOIN event_tbl ON event_tbl.ccode = country_tbl.ccode "
				+            " WHERE event_tbl.etype = 'I' AND event_tbl.ctime >= DATE_ADD(NOW(), INTERVAL -1 DAY) "
				+            " GROUP BY event_tbl.ccode "
				+            " ORDER BY cnt DESC "
				+            " LIMIT 10 ";

			const queryString = sqlQuery;

			conn.query(queryString, (err, rows) => {
				if (err) {
					logger.log('error', err);

					conn.release();

					reject({
						"success": false,
						"total": 0,
						"items": [],
						"intellTotal": 0
					});

				} else {
					logger.log('debug', 'getIntelligenceSummary():: queryString = ' + queryString);
					logger.log('debug', 'getIntelligenceSummary():: rowCount = ' + rows.length);

					resolve({
						"success": true,
						"total": rows.length,
						"items": rows,
						"intellTotal": totalCount
					});
				}
			});
		});
	};

	//--------------------------------------------------------------------------------
	//--2017/2/2, zorba
	//-- added co/generator facilities to make things simple enough
	co(function *() {
		try {
			let conn = yield getConnection();
			let totalCount = yield getRecordCount(conn);
			let result = yield getSelectRecord(conn, totalCount);
			conn.release();

			logger.log('debug', '$$^^--^^$$ - dashboard.getIntelligenceSummary(): co(function *() -->> : result = ' + JSON.stringify(result));
			res.json(result);
		} catch (error) {
			logger.log('error', '$$^^--^^$$ - dashboard.getIntelligenceSummary(): co(function *() -->> : error = ' + JSON.stringify(error));
			res.json(error);
		}
	});
};


//========================================================================================
// '/dashboard/connLogs24Hours/:sensorId'
// '/dashboard/connLogs24Hours/?sensorId=sensorId'
exports.getConnectionLogList24 = function(req, res) {
	console.log("==== Dashboard getConnectionLogList24 =============");
	console.log('info', "==== Dashboard getConnectionLogList24 - req.url: " + req.url);

	const reqParams = url.parse(req.url, true).query;
	const sensorId = reqParams.sensorId;

	console.log('getConnectionLogList24: sensorId = ' + sensorId);

	const today =  moment();
	const yesterday = moment(today).subtract(1, 'day');

	const todayTS =  moment(today).valueOf();
	const yesterdayTS = moment(yesterday).valueOf();

	// const endDT =  moment(todayTS).format('YYYY-MM-DD HH:mm:ss');
	const startDT = moment(yesterdayTS).format('YYYY-MM-DD HH:mm:ss');

	const mysql = exports.model;

	//------------------------------------------------------------------------
	const getConnection = () => {
		return new Promise((resolve, reject) => {
			mysql.getConnection((err, conn) => {
				if (conn) {
					resolve(conn);
				} else {
					logger.log('error', 'conn is null');

					reject({
						"success": false,
						"total": 0,
						"rows": []
					});
				}
			});
		});
	};

	//------------------------------------------------------------------------
	//-- DEBUG
	//-- a single record
	//-- mysql a row
	// row = {
	// 	"ft":"2016-08-11 19:10:05",
	// 	"tt":"2016-08-11 20:10:05",
	// 	"time":"2016-08-11 20:00:00",
	// 	"conn":119794,
	// 	"ED_DATE":"2016-08-12 19:10:05"
	// }
	const getSelectRecord = (conn) => {
		return new Promise((resolve, reject) => {
			const sqlQuery = "  SELECT ft, tt, "
				+             "        ifnull(time, ft) time, "
				+             "        ifnull(conn,0) conn, ifnull(http,0) http, ifnull(files,0) files, ifnull(dns,0) dns, "
				+             "        DATE_ADD(?, INTERVAL +1*1 DAY) ED_DATE  "
				+             " FROM ( "
				+             "	    SELECT * FROM ( "
				+             "              SELECT  DATE_ADD(?, INTERVAL +1*( H + T*4 ) HOUR) ft, "
				+             "                      DATE_ADD(?, INTERVAL +1*( H + T*4 )+1 HOUR) tt "
				+             "               FROM (SELECT 0 H UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 ) a, "
				+             "                    (SELECT 0 T UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 ) b "
				+             "               ORDER BY ft "
				+             "     ) t1 "
				+             " ) timeTable "
				//--- +             " LEFT OUTER JOIN (SELECT * FROM PacketCyber.stathour_tbl WHERE sensid = ?) t1 "
				+             " LEFT OUTER JOIN (SELECT * FROM PacketCyber.stathour_tbl ) t1 "
				+             "      ON timeTable.ft <= t1.time AND timeTable.tt > t1.time "
				+             " ORDER BY time ";

			// const sqlParams = [startDT, startDT, startDT, sensorId];
			const sqlParams = [startDT, startDT, startDT];
			const queryString = conn.format(sqlQuery, sqlParams);

			conn.query(queryString, (err, rows) => {
				if (err) {
					logger.log('error', err);
					reject({
						"success": false,
						"total": 0,
						"items" : []
					});
					throw err;
				} else {
					logger.log('debug', 'getConnectionLogList24():: queryString = ' + queryString);
					logger.log('debug', 'getConnectionLogList24():: rowCount = ' + rows.length);

					let result = {};
					if (rows.length > 0) {
						result = {
							"success": true,
							"total": rows.length,
							"items" : rows
						};
					} else {
						result = {
							"success": true,
							"total": 0,
							"items" : []
						};
					}
					resolve(result);
				}
			});
		});
	};

	//--------------------------------------------------------------------------------
	//--2017/2/2, zorba
	//-- added co/generator facilities to make things simple enough
	co(function *() {
		try {
			let conn = yield getConnection();
			let result = yield getSelectRecord(conn);
			conn.release();

			logger.log('debug', '$$^^--^^$$ - dashboard.getConnectionLogList24(): co(function *() -->> :' +
				' result.total = ' + JSON.stringify(result.total));
			res.json(result);
		} catch (error) {
			logger.log('error', '$$^^--^^$$ - dashboard.getConnectionLogList24(): co(function *() -->> : error = ' + JSON.stringify(error));
			res.json(error);
		}
	});
};


exports.getConnectionLogListLastOneHour = function(req, res) {
	console.log("==== Dashboard getConnectionLogListLastOneHour =============");
	console.log('info', "==== Dashboard getConnectionLogListLastOneHour - req.url: " + req.url);

	const reqParams = url.parse(req.url, true).query;
	const sensorId = reqParams.sensorId;

	console.log('getConnectionLogListLastOneHour: sensorId = ' + sensorId);

	const currentTime =  moment().valueOf();
	const oneHourBeforeTime = moment(currentTime).subtract(1, 'hour').valueOf();

	const startDT = moment(oneHourBeforeTime).format('YYYY-MM-DD HH:mm:ss');

	const mysql = exports.model;

	//------------------------------------------------------------------------
	const getConnection = () => {
		return new Promise((resolve, reject) => {
			mysql.getConnection((err, conn) => {
				if (conn) {
					resolve(conn);
				} else {
					logger.log('error', 'conn is null');

					reject({
						"success": false,
						"total": 0,
						"items" : []
					});
				}
			});
		});
	};

	//------------------------------------------------------------------------
	//-- DEBUG
	//-- mysql a row
	// row(0) = {
	// 	"ft":"2016-08-12 18:26:19",
	// 	"tt":"2016-08-12 19:26:19",
	// 	"time":"2016-08-12 18:27:00",
	// 	"conn":4433,
	// 	"ED_DATE":"2016-08-13 18:26:19"
	// }
	const getSelectRecord = (conn) => {
		return new Promise((resolve, reject) => {
			const sqlQuery = " SELECT ft, tt, "
				+             "        ifnull(time, ft) time, "
				+             "        ifnull(conn,0) conn, ifnull(http,0) http, ifnull(files,0) files, ifnull(dns,0) dns, "
				+             "        DATE_ADD(?, INTERVAL +1*1 DAY) ED_DATE  "
				+             " FROM ( "
				+             "	    SELECT * FROM ( "
				+             "              SELECT  DATE_ADD(?, INTERVAL +1*( H + T*4 ) HOUR) ft, "
				+             "                      DATE_ADD(?, INTERVAL +1*( H + T*4 )+1 HOUR) tt "
				+             "               FROM (SELECT 0 H UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 ) a, "
				+             "                    (SELECT 0 T UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 ) b "
				+             "               ORDER BY ft "
				+             "     ) t1 "
				+             " ) timeTable "
				//--- +             " LEFT OUTER JOIN (SELECT * FROM PacketCyber.statmin_tbl WHERE sensid = ?) t1 "
				+             " LEFT OUTER JOIN (SELECT * FROM PacketCyber.statmin_tbl ) t1 "
				+             "      ON timeTable.ft <= t1.time AND timeTable.tt > t1.time "
				+             " ORDER BY time "
				+             " LIMIT 60; ";

			// const sqlParams = [startDT, startDT, startDT, sensorId];
			const sqlParams = [startDT, startDT, startDT];
			const queryString = conn.format(sqlQuery, sqlParams);

			conn.query(queryString,  function(err, rows) {
				if (err) {
					logger.log('error', err);
					reject({
						"success": false,
						"total": 0,
						"items" : []
					});
					throw err;
				} else {
					logger.log('debug', 'getConnectionLogListLastOneHour():: queryString = ' + queryString);
					logger.log('debug', 'getConnectionLogListLastOneHour():: rowCount = ' + rows.length);

					let result = {};
					if (rows.length > 0) {
						result = {
							"success": true,
							"total": rows.length,
							"items" : rows
						};
					} else {
						result = {
							"success": true,
							"total": 0,
							"items" : []
						};
					}
					resolve(result);
				}
			});
		});
	};

	//--------------------------------------------------------------------------------
	//--2017/2/2, zorba
	//-- added co/generator facilities to make things simple enough
	co(function *() {
		try {
			let conn = yield getConnection();
			let result = yield getSelectRecord(conn);
			conn.release();

			logger.log('debug', '$$^^--^^$$ - dashboard.getConnectionLogListLastOneHour(): co(function *() -->> : result.total = ' + JSON.stringify(result.total));
			res.json(result);
		} catch (error) {
			logger.log('error', '$$^^--^^$$ - dashboard.getConnectionLogListLastOneHour(): co(function *() -->> : error = ' + JSON.stringify(error));
			res.json(error);
		}
	});
};


//-- 2014/12/26
//-------------------------------------------------------
// System Info
//-------------------------------------------------------
// exports.getSystemInfoData = function(req, res) {
// 	let uri = url.parse(req.url).pathname;
// 	logger.log('info', "application::controller::dashboard::getSystemInfoData() -->> req.uri: " + uri);
//
// 	let sysinfo = {};
//
// 	//---------------------------------------
// 	//-- memory info
// 	sysinfo.totalMem = os.totalmem();
// 	sysinfo.freeMem = os.freemem();
// 	sysinfo.usedMem = sysinfo.totalMem - sysinfo.freeMem;
//
// 	//-----------------------
// 	//-- 2015/4/6, added
// 	//-- calculate both actual Mem Used and actual Mem Free
// 	if (os.platform().toLowerCase() === 'linux') {
// 		logger.log('info', "application::controller::dashboard:: /proc/meminfo ========");
//
// 		try {
// 			let data = fs.readFileSync("/proc/meminfo", 'utf-8');
// 			let BUFF_PATTERN = /^Buffers\:\s+(\d+)\s+.*$/m;
// 			let CACHED_PATTERN = /^Cached\:\s+(\d+)\s+.*$/m;
//
// 			let bufferSize = 0;
// 			let buffersResult = data.match(BUFF_PATTERN);
//
// 			if (buffersResult != null) {
// 				bufferSize = (+buffersResult[1]);
// 			} else {
// 			}
//
// 			let cachedSize = 0;
// 			let cachedResult = data.match(CACHED_PATTERN);
//
// 			if (cachedResult != null) {
// 				cachedSize = (+cachedResult[1]);
// 			} else {
// 				;
// 			}
//
// 			sysinfo.freeMem = sysinfo.freeMem + ((bufferSize + cachedSize) * 1024);
// 			sysinfo.usedMem = sysinfo.usedMem - ((bufferSize + cachedSize) * 1024);
//
// 			// logger.log('info', "MEM USAGE freeMem: " + sysinfo.freeMem);
// 			// logger.log('info', "MEM USAGE usedMem: " + sysinfo.usedMem);
//
// 		} catch (err) {
// 			logger.log('error', "application::controller::dashboard:: /proc/meminfo = " + err);
// 		}
// 	}
//
// 	// logger.log('info', "MEM USAGE freeMem: " + sysinfo.freeMem);
// 	// logger.log('info', "MEM USAGE usedMem: " + sysinfo.usedMem);
// 	// logger.log('info', "MEM USAGE totalMem: " + sysinfo.totalMem);
//
//
// 	//---------------------------------------
// 	//-- cpu info
// 	let cpu = os.cpus();
//
// 	let counter = 0;
// 	let total = 0;
//
// 	let free = 0;
// 	let sys = 0;
// 	let user = 0;
//
// 	for (let i = 0; i<cpu.length ; i++) {
// 		counter++;
// 		total = parseFloat(cpu[i].times.idle) +
// 			parseFloat(cpu[i].times.sys) +
// 			parseFloat(cpu[i].times.user) +
// 			parseFloat(cpu[i].times.irq) +
// 			parseFloat(cpu[i].times.nice);
//
// 		// logger.log('info', "CPU USAGE All["+i+"]: " + JSON.stringify(cpu[i].times));
//
// 		free += 100 * (parseFloat(cpu[i].times.idle)/total);
// 		sys += 100 * (parseFloat(cpu[i].times.sys + cpu[i].times.irq + cpu[i].times.nice)/total);
// 		user += 100 * (parseFloat(cpu[i].times.user)/total);
// 	}
// 	sysinfo.cpuUsage = ((user/counter) + (sys/counter)).toFixed(2);
// 	sysinfo.freeCPU = (free/counter).toFixed(2);
// 	sysinfo.sysCPU = (sys/counter).toFixed(2);
// 	sysinfo.userCPU = (user/counter).toFixed(2);
//
// 	// logger.log('info', "CPU USAGE All: " + sysinfo.userCPU);
// 	// logger.log('info', "CPU USAGE userCPU: " + sysinfo.userCPU);
// 	// logger.log('info', "CPU USAGE freeCPU: " + sysinfo.freeCPU);
// 	// logger.log('info', "CPU USAGE sysCPU: " + sysinfo.sysCPU);
// 	// logger.log('info', "CPU USAGE cpuUsage: " + sysinfo.cpuUsage);
//
// 	//---------------------------------------
// 	//-- disk info
// 	// njds.drives(
// 	// 	function (err, drives) {
// 	// 		njds.drivesDetail(
// 	// 			drives,
// 	// 			function (err, data) {
// 	// 				for(let i = 0; i < 1; i++) {
// 	// 					logger.log('info', "application::controller::dashboard:: disk[" + i + "] = " + JSON.stringify(data[i]));
// 	// 					sysinfo.totalDisk = data[i].total;
// 	// 					sysinfo.usedDisk = data[i].used;
// 	// 					sysinfo.freeDisk = data[i].available;
// 	//
// 	// 					//---------------------------------------
// 	// 					//-- response data: JSON
// 	// 					res.json(sysinfo);
// 	// 				}
// 	// 			}
// 	// 		);
// 	// 	}
// 	// );
//
// 	//--------------------------------------------
// 	// 2016/7/19,
// 	// get disk usage. Takes mount point as first parameter
// 	disk.check('/', function(err, info) {
// 		let used = parseInt(info.total)-parseInt(info.available);
// 		// logger.log('info', "DISK USAGE AVAIL: " + info.available);
// 		// logger.log('info', "DISK USAGE USED: " + used);
// 		// logger.log('info', "DISK USAGE FREE: " + info.free);
// 		// logger.log('info', "DISK USAGE TOTAL: " + info.total);
//
// 		sysinfo.totalDisk = info.total;
// 		sysinfo.usedDisk = used;
// 		sysinfo.freeDisk = info.free;
//
// 		//---------------------------------------
// 		//-- response data: JSON
// 		res.json(sysinfo);
//
// 	});
// };


//-----------------
// 2016/10/07 added
//
exports.getLastAlertsList = function(req, res) {
	// let uri = url.parse(req.url).pathname;
	console.log("==== getLastAlertsList =============");
	logger.log('info', "application::controller::dashboard::getLastAlertsList() -->> ");

	const reqParams = url.parse(req.url, true).query;
	const sensorId = reqParams.sensorId;
	const fromIndex = parseInt(reqParams.fromIndex);
	const pageSize = parseInt(reqParams.pageSize);
	const startDTParam = parseInt(reqParams.startDT);
	const endDTParam = parseInt(reqParams.endDT);
	const startDT = new Date(startDTParam);
	const endDT = new Date(endDTParam);

	logger.log('debug', 'getLastAlertsList():: startDTParam = ' + startDTParam + ', startDate = ' + startDT);
	logger.log('debug', 'getLastAlertsList():: endDTParam = ' + endDTParam + ', endDate = ' + endDT);

	const mysql = exports.model;

	//------------------------------------------------------------------------
	const getConnection = () => {
		return new Promise((resolve, reject) => {
			mysql.getConnection((err, conn) => {
				if (conn) {
					resolve(conn);
				} else {
					logger.log('error', 'conn is null');

					reject({
						"success": false,
						"total": 0,
						"items" : []
					});
				}
			});
		});
	};

	//------------------------------------------------------------------------
	const getSelectRecord = (conn) => {
		return new Promise((resolve, reject) => {
			//--2016/9/8, zorba added c1, c2, c3, c4, c5 fields
			//-- C&C, Egg Down, Reconnaissance, Lateral Move., Exfiltration
			// ctime >= DATE_ADD(NOW(), INTERVAL -1 DAY)
			const sqlQuery = " SELECT aid, ctime, msg, srcip, num, T2.total, note, c1, c2, c3, c4, c5, num "
				+             "FROM ( "
				+             "	    SELECT MAX(@RNUM:=@RNUM+1) AS total "
				+             "     FROM (SELECT * FROM alert_tbl) AS T1, (SELECT @RNUM:=0) AS R "
				+             "     WHERE ctime >= DATE_ADD(NOW(), INTERVAL -1 DAY) "
				+             "     )  AS T2, alert_tbl T3 "
				+             "WHERE ctime >= DATE_ADD(NOW(), INTERVAL -1 DAY) "
				+             "ORDER BY ctime DESC "
				+             "LIMIT 10 ";

			const sqlParams = [];
			const queryString = conn.format(sqlQuery, sqlParams);

			conn.query(queryString, (err, rows) => {
				if (err) {
					reject({
						"success": false,
						"total": 0,
						"items" : []
					});
					throw err;
				} else {
					logger.log('debug', 'getLastAlertsList():: queryString = ' + queryString);
					logger.log('debug', 'getLastAlertsList():: rowCount = ' + rows.length);

					let result = {};
					if (rows.length > 0) {
						result = {
							"success": true,
							"total": rows.length,
							"items" : rows
						};
					} else {
						result = {
							"success": true,
							"total": 0,
							"items" : []
						};
					}
					resolve(result);
				}
			});
		});
	};

	//--------------------------------------------------------------------------------
	//--2017/2/2, zorba
	//-- added co/generator facilities to make things simple enough
	co(function *() {
		try {
			let conn = yield getConnection();
			let result = yield getSelectRecord(conn);
			conn.release();

			logger.log('debug', '$$^^--^^$$ - dashboard.getLastAlertsList(): co(function *() -->> : result.items.length = ' + JSON.stringify(result.items.length));
			res.json(result);
		} catch (error) {
			logger.log('error', '$$^^--^^$$ - dashboard.getLastAlertsList(): co(function *() -->> : error = ' + JSON.stringify(error));
			res.json(error);
		}
	});
};


//------------------------------------------------------------------------
//-- 2017/9/15: (NEW) get records from file_alert_tbl
//========================================================================
// 	MariaDB [PacketCyber]> desc file_alert_tbl;
// 	+----------+---------------+------+-----+---------+----------------+
// 	| Field    | Type          | Null | Key | Default | Extra          |
// 	+----------+---------------+------+-----+---------+----------------+
// 	| aid      | bigint(20)    | NO   | PRI | NULL    | auto_increment |
// 	| md5      | char(32)      | NO   | MUL | NULL    |                |
// 	| ctime    | datetime(3)   | NO   | MUL | NULL    |                |
// 	| eid      | varchar(100)  | NO   | MUL | NULL    |                |
// 	| priority | tinyint(4)    | NO   |     | NULL    |                |
// 	| type     | tinyint(4)    | NO   |     | NULL    |                |
// 	| srcip    | varchar(50)   | NO   | MUL | NULL    |                |
// 	| msg      | varchar(1024) | NO   |     | NULL    |                |
// 	| state    | tinyint(4)    | NO   |     | NULL    |                |
// 	| rtime    | datetime(3)   | NO   |     | NULL    |                |
// 	| user     | varchar(50)   | NO   |     | NULL    |                |
// 	| memo     | varchar(1024) | NO   |     | NULL    |                |
// 	+----------+---------------+------+-----+---------+----------------+
// 		12 rows in set (0.00 sec)
//------------------------------
exports.getLastFileAlertsList = function(req, res) {
	// let uri = url.parse(req.url).pathname;
	console.log("==== getLastFileAlertsList =============");
	logger.log('info', "application::controller::dashboard::getLastFileAlertsList() -->> ");

	const reqParams = url.parse(req.url, true).query;
	const sensorId = reqParams.sensorId;
	const fromIndex = parseInt(reqParams.fromIndex);
	const pageSize = parseInt(reqParams.pageSize);
	const startDTParam = parseInt(reqParams.startDT);
	const endDTParam = parseInt(reqParams.endDT);
	const startDT = new Date(startDTParam);
	const endDT = new Date(endDTParam);

	logger.log('debug', 'getLastFileAlertsList():: startDTParam = ' + startDTParam + ', startDate = ' + startDT);
	logger.log('debug', 'getLastFileAlertsList():: endDTParam = ' + endDTParam + ', endDate = ' + endDT);

	const mysql = exports.model;

	//------------------------------------------------------------------------
	const getConnection = () => {
		return new Promise((resolve, reject) => {
			mysql.getConnection((err, conn) => {
				if (conn) {
					resolve(conn);
				} else {
					logger.log('error', 'conn is null');

					reject({
						"success": false,
						"total": 0,
						"items" : []
					});
				}
			});
		});
	};

	//------------------------------------------------------------------------
	const getFileAlertRecords = (conn) => {
		return new Promise((resolve, reject) => {
			const sqlQuery = " SELECT * "
				+             "FROM file_alert_tbl "
				+             "WHERE ctime >= DATE_ADD(NOW(), INTERVAL -7 DAY) "
				+             "AND priority = 3 OR priority = 2 "
				+             "ORDER BY priority DESC, ctime DESC "
				+             "LIMIT 100 ";
			//-- priority = 1: 위험, 2: 주의, 3: 점검

			const sqlParams = [];
			const queryString = conn.format(sqlQuery, sqlParams);

			conn.query(queryString, (err, rows) => {
				if (err) {
					reject({
						"success": false,
						"total": 0,
						"items" : []
					});
					throw err;
				} else {
					logger.log('debug', 'getFileAlertRecords():: queryString = ' + queryString);
					logger.log('debug', 'getFileAlertRecords():: rowCount = ' + rows.length);

					// if (rows.length > 0) {
					// 	rows.forEach((record, index, array) => {
					// 		logger.log('debug', `getFileAlertRecords(${index}):: ${JSON.stringify(record)}`);
					// 	});
					// }

					let result = {};
					if (rows.length > 0) {
						result = {
							"success": true,
							"total": rows.length,
							"items" : rows
						};
					} else {
						result = {
							"success": true,
							"total": 0,
							"items" : []
						};
					}

					resolve(result);
				}
			});
		});
	};

	//------------------------------------------------------------------------
	const getTotalDangerRecordCount = (conn) => {
		return new Promise((resolve, reject) => {
			const sqlQuery = " SELECT count(*) as totalDangerCount "
				+             "FROM file_alert_tbl "
				+             "WHERE ctime >= DATE_ADD(NOW(), INTERVAL -7 DAY) "
				+             "AND priority = 3 "
				// +             "ORDER BY priority DESC, ctime DESC "
				;
			//-- priority = 1: 위험, 2: 주의, 3: 점검

			const sqlParams = [];
			const queryString = conn.format(sqlQuery, sqlParams);

			conn.query(queryString, (err, rows) => {
				if (err) {
					reject({
						"success": false,
						"totalDangerCount" : null
					});
					throw err;
				} else {
					logger.log('debug', 'getLastFileAlertsList()::getTotalDangerRecordCount() - queryString = ' + queryString);
					logger.log('debug', 'getLastFileAlertsList()::getTotalDangerRecordCount() - rowCount = ' + rows.length);

					if (rows.length > 0) {
						rows.forEach((record) => {
							logger.log('debug', `getTotalDangerRecordCount():: ${JSON.stringify(record)}`);
						});
					}

					let result = {};
					if (rows.length > 0) {
						result = {
							"success": true,
							"totalDangerCount" : rows[0].totalDangerCount
						};
					} else {
						result = {
							"success": true,
							"totalDangerCount" : rows[0].totalDangerCount
						};
					}

					resolve(result);
				}
			});
		});
	};

	//------------------------------------------------------------------------
	const getProcessedDangerRecordCount = (conn) => {
		return new Promise((resolve, reject) => {
			const sqlQuery = " SELECT count(*) as processedDangerCount "
				+             "FROM file_alert_tbl "
				+             "WHERE ctime >= DATE_ADD(NOW(), INTERVAL -7 DAY) "
				+             "AND priority = 3 AND state != 0 "
				// +             "ORDER BY priority ASC, ctime DESC "
			;
			//-- priority = 3: 위험, 2: 주의, 1: 점검

			const sqlParams = [];
			const queryString = conn.format(sqlQuery, sqlParams);

			conn.query(queryString, (err, rows) => {
				if (err) {
					reject({
						"success": false,
						"processedDangerCount" : null
					});
					throw err;
				} else {
					logger.log('debug', 'getLastFileAlertsList()::getProcessedDangerRecordCount() - queryString = ' + queryString);
					logger.log('debug', 'getLastFileAlertsList()::getProcessedDangerRecordCount() - rowCount = ' + rows.length);

					if (rows.length > 0) {
						rows.forEach((record) => {
							logger.log('debug', `getProcessedDangerRecordCount():: ${JSON.stringify(record)}`);
						});
					}

					let result = {};
					if (rows.length > 0) {
						result = {
							"success": true,
							"processedDangerCount" : rows[0].processedDangerCount
						};
					} else {
						result = {
							"success": true,
							"processedDangerCount" : rows[0].processedDangerCount
						};
					}

					resolve(result);
				}
			});
		});
	};

	//------------------------------------------------------------------------
	const getTotalWarningRecordCount = (conn) => {
		return new Promise((resolve, reject) => {
			const sqlQuery = " SELECT count(*) as totalWarningCount "
				+             "FROM file_alert_tbl "
				+             "WHERE ctime >= DATE_ADD(NOW(), INTERVAL -7 DAY) "
				+             "AND priority = 2 "
				// +             "ORDER BY priority ASC, ctime DESC "
			;
			//-- priority = 3: 위험, 2: 주의, 1: 점검

			const sqlParams = [];
			const queryString = conn.format(sqlQuery, sqlParams);

			conn.query(queryString, (err, rows) => {
				if (err) {
					reject({
						"success": false,
						"totalWarningCount" : null
					});
					throw err;
				} else {
					logger.log('debug', 'getLastFileAlertsList()::getTotalWarningRecordCount() - queryString = ' + queryString);
					logger.log('debug', 'getLastFileAlertsList()::getTotalWarningRecordCount() - rowCount = ' + rows.length);

					if (rows.length > 0) {
						rows.forEach((record) => {
							logger.log('debug', `getTotalWarningRecordCount():: ${JSON.stringify(record)}`);
						});
					}

					let result = {};
					if (rows.length > 0) {
						result = {
							"success": true,
							"totalWarningCount" : rows[0].totalWarningCount
						};
					} else {
						result = {
							"success": true,
							"totalWarningCount" : rows[0].totalWarningCount
						};
					}

					resolve(result);
				}
			});
		});
	};

	//------------------------------------------------------------------------
	const getProcessedWarningRecordCount = (conn) => {
		return new Promise((resolve, reject) => {
			const sqlQuery = " SELECT count(*) as processedWarningCount "
				+             "FROM file_alert_tbl "
				+             "WHERE ctime >= DATE_ADD(NOW(), INTERVAL -7 DAY) "
				+             "AND priority = 2 AND state != 0 "
				// +             "ORDER BY priority ASC, ctime DESC "
			;
			//-- priority = 3: 위험, 2: 주의, 1: 점검

			const sqlParams = [];
			const queryString = conn.format(sqlQuery, sqlParams);

			conn.query(queryString, (err, rows) => {
				if (err) {
					reject({
						"success": false,
						"processedWarningCount" : null
					});
					throw err;
				} else {
					logger.log('debug', 'getLastFileAlertsList()::getProcessedWarningRecordCount() - queryString = ' + queryString);
					logger.log('debug', 'getLastFileAlertsList()::getProcessedWarningRecordCount() - rowCount = ' + rows.length);

					if (rows.length > 0) {
						rows.forEach((record) => {
							logger.log('debug', `getProcessedWarningRecordCount():: ${JSON.stringify(record)}`);
						});
					}

					let result = {};
					if (rows.length > 0) {
						result = {
							"success": true,
							"processedWarningCount" : rows[0].processedWarningCount
						};
					} else {
						result = {
							"success": true,
							"processedWarningCount" : rows[0].processedWarningCount
						};
					}

					resolve(result);
				}
			});
		});
	};

	//------------------------------------------------------------------------
	const getTotalCautionRecordCount = (conn) => {
		return new Promise((resolve, reject) => {
			const sqlQuery = " SELECT count(*) as totalCautionCount "
				+             "FROM file_alert_tbl "
				+             "WHERE ctime >= DATE_ADD(NOW(), INTERVAL -7 DAY) "
				+             "AND priority = 1 "
				// +             "ORDER BY priority ASC, ctime DESC "
			;
			//-- priority = 3: 위험, 2: 주의, 1: 점검

			const sqlParams = [];
			const queryString = conn.format(sqlQuery, sqlParams);

			conn.query(queryString, (err, rows) => {
				if (err) {
					reject({
						"success": false,
						"totalCautionCount" : null
					});
					throw err;
				} else {
					logger.log('debug', 'getLastFileAlertsList()::getTotalCautionRecordCount() - queryString = ' + queryString);
					logger.log('debug', 'getLastFileAlertsList()::getTotalCautionRecordCount() - rowCount = ' + rows.length);

					if (rows.length > 0) {
						rows.forEach((record) => {
							logger.log('debug', `getTotalCautionRecordCount():: ${JSON.stringify(record)}`);
						});
					}

					let result = {};
					if (rows.length > 0) {
						result = {
							"success": true,
							"totalCautionCount" : rows[0].totalCautionCount
						};
					} else {
						result = {
							"success": true,
							"totalCautionCount" : rows[0].totalCautionCount
						};
					}

					resolve(result);
				}
			});
		});
	};

	//--------------------------------------------------------------------------------
	//--2017/2/2, zorba
	//-- added co/generator facilities to make things simple enough
	co(function *() {
		try {
			let conn = yield getConnection();
			let result = yield getFileAlertRecords(conn);
			let totalDanger = yield getTotalDangerRecordCount(conn);
			let processedDanger = yield getProcessedDangerRecordCount(conn);
			let totalWarning = yield getTotalWarningRecordCount(conn);
			let processedWarning = yield getProcessedWarningRecordCount(conn);
			let cautionCount = yield getTotalCautionRecordCount(conn);

			conn.release();

			result.totalDangerCount = totalDanger.totalDangerCount;
			result.processedDangerCount = processedDanger.processedDangerCount;
			result.totalWarningCount = totalWarning.totalWarningCount;
			result.processedWarningCount = processedWarning.processedWarningCount;
			result.totalCautionCount = cautionCount.totalCautionCount;

			logger.log('debug', '$$^^--^^$$ - dashboard.getLastFileAlertsList(): co(function *() -->> : result.items.length = ' + JSON.stringify(result.items.length));
			res.json(result);
		} catch (error) {
			logger.log('error', '$$^^--^^$$ - dashboard.getLastFileAlertsList(): co(function *() -->> : error = ' + JSON.stringify(error));
			res.json(error);
		}
	});
};