const express = require('express');
const morgan = require('morgan');
const bodyParser = require('body-parser');
const timeout = require('connect-timeout');
const methodOverride = require('method-override');
const expressSession = require('express-session');
const cookieParser = require('cookie-parser');
const favicon = require('serve-favicon');
// const index = require('serve-index');
const serveStatic = require('serve-static');
const errorHandler = require('errorhandler');

const fs = require('fs');
// const https = require('https');
// const http = require('http');
const path = require('path');
// const mysql = require('mysql');
const proxy = require('http-proxy-middleware');

const logger = require('./model/logger');
const config_data = require('./config/config');
const mysql_pool = require('./model/mysql-model').mysqlPool;
const kafka_producer = require('./model/kafka-producer').kafkaProducer;
const expApp = express();

//-------------------------------------------------
//-- 2014/11/14, added logger module 'winston' and 'morgan'
//-------------------------------------------------
logger.log('info', '=============================================');
logger.log('info', 'Start Wifi-Receiver Node Server and Start Logging.... ');
logger.log('info', '=============================================');

//-------------------------------------------------
//-- 2015/1/21, setup morgan for DEV only
//-------------------------------------------------
if (expApp.get('env') == 'production') {
} else {
	expApp.use(morgan('dev', { stream: logger.stream } ));
}

//-------------------------------------------------
// Exception Handler
//-------------------------------------------------
process.on('uncaughtException', (err) => {
	logger.log('error', 'Caught Exception: ' + err);
});

//-------------------------------------------------
// development only
//-------------------------------------------------
if ('development' == expApp.get('env')) {
	expApp.use(errorHandler({
		dumpExceptions: true,
		showStack: true
	}));
} else {
	expApp.use(errorHandler());
}

//-------------------------------------------------
// configuration
//-------------------------------------------------
expApp.set('port', config_data.http_port);
// expApp.set('views', __dirname + '/views');

// expApp.set('view engine', 'ejs');

// expApp.use(favicon(__dirname + '/public/xxx.ico', {}));


expApp.use(cookieParser('mycookie'));
expApp.use(expressSession({
	secret: config_data.secret,
	resave: true,
	saveUninitialized: true
}));

// for parsing application/json
expApp.use(bodyParser.json());
expApp.use(bodyParser.text());
// for x-www-form-urlencoded form
expApp.use(bodyParser.urlencoded({ extended: true }));

expApp.use(methodOverride());

//-------------------------------------------------
//-- 2015/3/17, configure our app to handle CORS requests
//-------------------------------------------------
expApp.use((req, res, next) => {
	res.setHeader('Access-Control-Allow-Origin', '*');
	res.setHeader('Access-Control-Allow-Methods', 'GET, POST');
	res.setHeader('Access-Control-Allow-Headers', 'X-Requested-With,content-type, Authorization');
	next();
});

expApp.use(serveStatic(path.join(__dirname, 'public')));



const mainRouter = require('./router')({
	express: express,
	mysql_pool: mysql_pool,
	zookeeper_options: config_data.zookeeper_options,
	kafka_producer: kafka_producer, //-- 2017/11/16 ADDED
	kafka_options: config_data.kafka_options,
	//-- 2016/6/7, added
	sensor_config: config_data.sensor_config
});

//----------------------------------------------------------------------
//-- 2017/8/1, added http-proxy server
// proxy middleware options
//----------------------------------------------------------------------
// mount `proxyServer` in web server
// expApp.use('/analysis/backend/**', proxyServer);

expApp.use('/StatusReport', proxy({
		target: "http://" + config_data.http_options.http_proxy_host + ":" + config_data.http_options.http_proxy_port,        //-- target host
		changeOrigin: true,                     //-- needed for virtual hosted sites
		logLevel: 'debug',
		// ws: true,                            //-- proxy websockets
		pathRewrite: {
			'^/StatusReport': '/StatusReport',   //-- rewrite path
		}
	}
));

// expApp.use('/EventReceiver', proxy({
// 		target: "http://localhost:9000",        //-- target host
// 		changeOrigin: true,                     //-- needed for virtual hosted sites
// 		logLevel: 'debug',
// 		// ws: true,                            //-- proxy websockets
// 		pathRewrite: {
// 			'^/EventReceiver': '/EventReceiver',   //-- rewrite path
// 		}
// 	}
// ));

expApp.use('/StatusMessage', proxy({
		target: "http://" + config_data.http_options.http_proxy_host + ":" + config_data.http_options.http_proxy_port,       //-- target host
		changeOrigin: true,                     //-- needed for virtual hosted sites
		logLevel: 'debug',
		// ws: true,                            //-- proxy websockets
		pathRewrite: {
			'^/StatusMessage': '/StatusMessage',   //-- rewrite path
		}
	}
));


expApp.use('/StationLayoutInfo', proxy({
		target: "http://" + config_data.http_options.http_proxy_host + ":" + config_data.http_options.http_proxy_port,        //-- target host
		changeOrigin: true,                     //-- needed for virtual hosted sites
		logLevel: 'debug',
		// ws: true,                            //-- proxy websockets
		pathRewrite: {
			'^/StationLayoutInfo': '/StationLayoutInfo',   //-- rewrite path
		}
	}
));

expApp.use("/", mainRouter);

expApp.listen(config_data.http_port, () => {
	console.log('Wifi Receiver : listening on port:' + config_data.http_port);
});

logger.debug('-->> sensor_config.sensor_list :' + JSON.stringify(config_data.sensor_config.sensor_list));
logger.debug('-->> process.NODE_ENV :' + expApp.get('env'));


process.on('SIGINT', () => {
	logger.debug('process.on("SIGINT"),...');
	logger.debug('-->> mysql_pool_manager.end()');

	mysql_pool.end((err) => {
		if (err) {
			logger.error("mysql_pool.end() -->> gets error...");
		} else {
			logger.warn("mysql_pool.end() -->> gets in SUCCESS..");
		}
	});

	logger.debug('Node server is going down...in 2 seconds..');

	setTimeout(() => {
		logger.debug('Node server is going down...');
		process.exit();
	}, 2000);

	kafka_producer.close(() => {
		"use strict";
		logger.debug('Kafka Client is going close()...');
	})
});

process.on('exit', (code) => {
	logger.debug('process.on("exit"),...');

	logger.debug('Node server is EXITed : code = ', code);
});
