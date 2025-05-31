//
//
//
const fs = require('fs');
const toml = require('toml');

let config_data = null;


const cwd = process.cwd();
console.log("config/config() -->> cwd: " + process.cwd());

try {
	const data = fs.readFileSync(process.cwd() + '/config/config.toml');
	config_data = toml.parse(data);
	console.log(JSON.stringify(config_data));
} catch (e) {
	console.error("Parse Error in config.toml -->> line: "
		+ e.line + ", column: " + e.column + ": " + e.message);
}


const http_options = {
	http_host: config_data.http_options.http_host,
	http_port: config_data.http_options.http_port,
	http_proxy_host: config_data.http_options.http_proxy_host,
	http_proxy_port: config_data.http_options.http_proxy_port
};

const zookeeper_options = config_data.zookeeper_options;
const kafka_options = config_data.kafka_options;
//-- 2018/4/25, ADDED server_options
const server_options = config_data.server_options;
const mysql_options = config_data.mysql_options;


const mysql_config = {
	connectionLimit: mysql_options.connectionLimit || 50,
	//-- UNIX Domain Socket if available
	socketPath: mysql_options.socketPath,
	host: mysql_options.host || 'localhost',
	port: mysql_options.port || 3306,
	user: mysql_options.user || 'root',
	password: mysql_options.password || 'unisem',
	database: mysql_options.database || 'passenger_flows'
};

//-- 2016/6/7, added
const sensor_config = {
	sensor_list : config_data.sensor_config.sensor_list || [ "sensor1" ]
};



module.exports = {
	http_host: http_options.http_host,
	http_port: http_options.http_port || (process.env.PORT || 8080),
	http_options: http_options,

	zookeeper_options: zookeeper_options,
	kafka_options: kafka_options,

	secret: 'passenger_flows_seceret',
	db_config: mysql_config,

	//-- 2018/4/25, ADDED server_options
	server_options: server_options,
	sensor_config: sensor_config,
};

