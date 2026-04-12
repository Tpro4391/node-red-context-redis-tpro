/**
 * Copyright JS Foundation and other contributors, http://js.foundation
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 **/

const redis = require('redis');
const util = process.env.NODE_RED_HOME ?
    require(require.resolve('@node-red/util', { paths: [process.env.NODE_RED_HOME] })).util :
    require('@node-red/util').util;
const log = process.env.NODE_RED_HOME ?
    require(require.resolve('@node-red/util', { paths: [process.env.NODE_RED_HOME] })).log :
    require('@node-red/util').log;

const safeJSONStringify = require('json-stringify-safe');

const setScript = `
    -- get the value of key
    local data = redis.call('GET', KEYS[1]);
    if data then
        data = cjson.decode(data);
    else
        data = {}
    end
    -- parse path
    local path = data;
    local next_key;
    for i = 1, #ARGV-1 do
        next_key = tonumber(ARGV[i]);
        if next_key then
            next_key = next_key + 1;
        else
            next_key = ARGV[i]
        end
        if i == #ARGV-1 then
            break;
        end
        if not path[next_key] then
            path[next_key] = {};
        end
        path = path[next_key];
    end
    path[next_key] = cjson.decode(ARGV[#ARGV]);
    -- convert and set the value
    return redis.call('SET', KEYS[1], cjson.encode(data));
`;

const deleteScript = `
    -- get the value of key
    local data = redis.call('GET', KEYS[1]);
    if data then
        data = cjson.decode(data);
    end
    -- parse path
    local path = data;
    local next_key = tonumber(ARGV[1]);
    for i = 2, #ARGV do
        if not path then
            return 0;
        end
        if next_key then
            path = path[next_key+1];
        else
            path = path[ARGV[i-1]];
        end
        next_key = tonumber(ARGV[i]);
    end
    -- delete the property
    if next_key and path[next_key+1] then
        table.remove(path, next_key+1);
    elseif path[ARGV[#ARGV]] then
        path[ARGV[#ARGV]] = nil;
    else
    -- return if try to delete non-existent value
        return 0
    end
    -- convert and set the value
    return redis.call('SET', KEYS[1], cjson.encode(data));
`;

function stringify(value) {
    let hasCircular;
    let result = safeJSONStringify(value, null, null, function (k, v) { hasCircular = true; });
    return { json: result, circular: hasCircular };
}

function addPrefix(prefix, scope, key) {
    if (prefix) {
        scope = prefix + ':' + scope;
    }
    return scope + ':' + key;
}

function removePrefix(prefix, scope, key) {
    if (prefix) {
        key = key.substring((prefix + ':').length);
    }
    return key.substring((scope + ':').length);
}

function Redis(config) {
    let url = config.url;
    if (!url) {
        const host = config.host || '127.0.0.1';
        const port = config.port || 6379;
        const db = config.db || 0;
        const auth = config.password ? `:${config.password}@` : '';
        url = `redis://${auth}${host}:${port}/${db}`;
    }

    this.prefix = config.prefix;
    this.clientOptions = {
        url: url
    };
    if (config.tls) {
        this.clientOptions.socket = {
            tls: true,
            ...config.tls
        };
    }
    this.client = null;
    this.knownCircularRefs = {};
}

Redis.prototype.open = async function () {
    this.client = redis.createClient(this.clientOptions);
    this.client.on('error', err => log.error(err));
    await this.client.connect();

    this.setSHA = await this.client.scriptLoad(setScript);
    this.deleteSHA = await this.client.scriptLoad(deleteScript);
};

Redis.prototype.close = async function () {
    if (this.client) {
        await this.client.quit();
    }
};

Redis.prototype.get = async function (scope, key, callback) {
    try {
        if (!Array.isArray(key)) {
            key = [key];
        }

        // Filter duplicate root keys for mGet
        const rootKeys = key.map(k => util.normalisePropertyExpression(k)[0]).filter((k, index, self) => self.indexOf(k) === index);
        const mgetArgs = rootKeys.map(k => addPrefix(this.prefix, scope, k));

        const replies = await this.client.mGet(mgetArgs);

        let results = [];
        let data = {};

        for (let i = 0; i < rootKeys.length; i++) {
            try {
                if (replies[i]) {
                    data[rootKeys[i]] = JSON.parse(replies[i]);
                }
            } catch (err) {
                // If not JSON, ignore
                break;
            }
        }

        for (let i = 0; i < key.length; i++) {
            let value;
            try {
                value = util.getObjectProperty(data, key[i]);
            } catch (err) {
                if (err.code === 'INVALID_EXPR') {
                    return callback(err);
                }
                value = undefined;
            }
            results.push(value);
        }
        if (typeof callback === 'function') {
            callback(null, ...results);
        } else {
            return key.length === 1 ? results[0] : results;
        }
    } catch (err) {
        if (typeof callback === 'function') {
            callback(err);
        } else {
            throw err;
        }
    }
};

Redis.prototype.set = async function (scope, key, value, callback) {
    try {
        if (!Array.isArray(key)) {
            key = [key];
            value = [value];
        } else if (!Array.isArray(value)) {
            value = [value];
        }

        const multi = this.client.multi();
        let msetArgs = [];
        let delArgs = [];

        const keyParts = key.map(k => util.normalisePropertyExpression(k));

        for (let i = 0; i < key.length; i++) {
            if (i >= value.length) {
                value[i] = null;
            }
            keyParts[i][0] = addPrefix(this.prefix, scope, keyParts[i][0]);

            if (value[i] !== undefined) {
                const stringifiedContext = stringify(value[i]);

                if (stringifiedContext.circular && !this.knownCircularRefs[keyParts[i][0]]) {
                    log.warn(log._('context.localfilesystem.error-circular', { scope: keyParts[i][0] }));
                    this.knownCircularRefs[keyParts[i][0]] = true;
                } else {
                    delete this.knownCircularRefs[keyParts[i][0]];
                }

                if (delArgs.length > 0) {
                    multi.del(delArgs);
                    delArgs = [];
                }

                if (keyParts[i].length === 1) {
                    msetArgs.push(keyParts[i][0], stringifiedContext.json);
                } else {
                    if (msetArgs.length > 0) {
                        multi.mSet(msetArgs);
                        msetArgs = [];
                    }
                    const args = keyParts[i].slice(1).map(String);
                    args.push(stringifiedContext.json);

                    multi.evalSha(this.setSHA, {
                        keys: [keyParts[i][0]],
                        arguments: args
                    });
                }
            } else { // delete
                delete this.knownCircularRefs[keyParts[i][0]];

                if (msetArgs.length > 0) {
                    multi.mSet(msetArgs);
                    msetArgs = [];
                }
                if (keyParts[i].length === 1) {
                    delArgs.push(keyParts[i][0]);
                } else {
                    if (delArgs.length > 0) {
                        multi.del(delArgs);
                        delArgs = [];
                    }
                    const args = keyParts[i].slice(1).map(String);

                    multi.evalSha(this.deleteSHA, {
                        keys: [keyParts[i][0]],
                        arguments: args
                    });
                }
            }
        }

        if (msetArgs.length > 0) {
            multi.mSet(msetArgs);
        }
        if (delArgs.length > 0) {
            multi.del(delArgs);
        }

        await multi.exec();

        if (typeof callback === 'function') {
            callback(null);
        }
    } catch (err) {
        if (typeof callback === 'function') {
            callback(err);
        } else {
            throw err;
        }
    }
};

Redis.prototype.keys = async function (scope, callback) {
    try {
        const pattern = addPrefix(this.prefix, scope, '*');
        const results = [];
        for await (const k of this.client.scanIterator({ MATCH: pattern, COUNT: 1000 })) {
            results.push(removePrefix(this.prefix, scope, k));
        }
        if (typeof callback === 'function') {
            callback(null, results);
        } else {
            return results;
        }
    } catch (err) {
        if (typeof callback === 'function') {
            callback(err);
        } else {
            throw err;
        }
    }
};

Redis.prototype.delete = async function (scope) {
    const pattern = addPrefix(this.prefix, scope, '*');
    const keysToDelete = [];
    for await (const k of this.client.scanIterator({ MATCH: pattern, COUNT: 1000 })) {
        keysToDelete.push(k);
    }
    if (keysToDelete.length > 0) {
        await this.client.del(keysToDelete);
    }
};

Redis.prototype.clean = async function (activeNodes) {
    this.knownCircularRefs = {};
    const pattern = (this.prefix || '') + '*';
    const keysToDelete = [];

    for await (const fullKey of this.client.scanIterator({ MATCH: pattern, COUNT: 1000 })) {
        let key = this.prefix ? fullKey.substring(this.prefix.length + 1) : fullKey;

        let keep = key.startsWith("global:");
        if (!keep) {
            for (let i = 0; i < activeNodes.length; i++) {
                if (key.startsWith(activeNodes[i] + ":")) {
                    keep = true;
                    break;
                }
            }
        }

        if (!keep) {
            keysToDelete.push(fullKey);
        }

        if (keysToDelete.length >= 1000) {
            await this.client.del(keysToDelete);
            keysToDelete.length = 0;
        }
    }

    if (keysToDelete.length > 0) {
        await this.client.del(keysToDelete);
    }
};

module.exports = function (config) {
    return new Redis(config);
};
