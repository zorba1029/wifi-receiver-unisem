const path = require("path");
const moment = require('moment');
const winston = require('winston');
const nodeEnv = process.env.NODE_ENV || 'development';

winston.emitErrors = true;

// Define levels to be like log4j in java
const customLevels = {
	levels: {
		debug: 0,
		info: 1,
		warn: 2,
		error: 3
	},
	colors: {
		debug: 'blue',
		info: 'green',
		warn: 'yellow',
		error: 'red'
	}
};


let logger;

if (nodeEnv != 'development') {
	// create the main logger
	logger = new winston.Logger({
		level: 'debug',
		levels: customLevels.levels,

		transports: [
			//-- file logging
			//-- 2015/1/23, file rotation
			// new winston.transports.DailyRotateFile({
			new require('winston-daily-rotate-file') ({
				timestamp: function() { return moment(Date.now()).format("YYYY-MM-DD HH:mm:ss.SSS"); },
				level: 'debug',
				// filename: path.join("log", "main.log"),
				// prepend: true,
				// datePattern: '.yyyy-MM-dd',
				filename: path.join("log", "main-"),
				datePattern: 'yyyy-MM-dd.log',
				handleExceptions: true,
				json: false,
				maxsize: 100000000,
				maxFiles: 15,
				colorize: false
			})
		],

		exceptionHandlers: [
			new winston.transports.File({
				filename: 'exceptions.log'
			})
		],

		exitOnError: false
	});
} else {
	logger = new winston.Logger({
		level: 'debug',
		levels: customLevels.levels,

		transports: [
			//-- file logging
			//-- 2015/1/23, file rotation
			// new winston.transports.DailyRotateFile({
			new (require('winston-daily-rotate-file')) ({
				timestamp: function() { return moment().format("YYYY-MM-DD HH:mm:ss.SSS"); },
				level: 'debug',
				// filename: path.join("log", "main.log"),
				// prepend: true,
				// datePattern: '.yyyy-MM-dd',
				filename: path.join("log", "main-"),
				datePattern: 'yyyy-MM-dd.log',
				handleExceptions: true,
				json: false,
				maxsize: 100000000,
				maxFiles: 15,
				colorize: false
			}),

			//-- console logging
			new winston.transports.Console({
				timestamp: function() { return moment().format("YYYY-MM-DD HH:mm:ss.SSS"); },
				level: 'debug',
				handleExceptions: true,
				json: false,
				colorize: true
			})
		],

		exceptionHandlers: [
			new winston.transports.File({
				filename: 'exceptions.log'
			})
		],

		exitOnError: false
	});
}

// make winston aware of your awesome colour choices
winston.addColors(customLevels.colors);

module.exports = logger;
module.exports.stream = {
	write: function(message, encoding) {
		logger.info(message)
	}
};

