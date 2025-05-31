/**
 * User: HeungMook CHOI
 */
const mysql = require('mysql');
// const mysql = require('mysql2');
const db_config = require('../config/config').db_config;

//--------------------------------
//-- DB server
//--------------------------------

const passenger_pool  = mysql.createPool({
	connectionLimit: db_config.connectionLimit,
	host: db_config.host,
	port: db_config.port,
	user: db_config.user,
	password: db_config.password,
	database: db_config.database
});

exports.mysqlPool = passenger_pool;

//---------------------------------------------
//-- 2015/3/2, user_table create script
//
//create table user_table (
//	id int NOT NULL AUTO_INCREMENT,
//	username varchar(64) NOT NULL,
//	password varchar(128) NOT NULL,
//	userlevel varchar(32) default 'user',
//	locale varchar(4) default 'en',
//	PRIMARY KEY (id), UNIQUE KEY (username)
//) ENGINE=InnoDB AUTO_INCREMENT=1 DEFAULT CHARSET='utf8';