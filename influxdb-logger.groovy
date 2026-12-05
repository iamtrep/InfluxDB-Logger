/* groovylint-disable LineLength, MethodParameterTypeRequired, MethodReturnTypeRequired, MethodSize, NestedBlockDepth, NoDef, ParameterReassignment, PublicMethodsBeforeNonPublicMethods, UnnecessaryGString, UnnecessaryGetter, UnnecessaryObjectReferences, UnusedMethodParameter, VariableTypeRequired */
/*****************************************************************************************************************
 *  Source: https://github.com/HubitatCommunity/InfluxDB-Logger
 *
 *  Raw Source: https://raw.githubusercontent.com/HubitatCommunity/InfluxDB-Logger/master/influxdb-logger.groovy
 *
 *  Forked from: https://github.com/codersaur/SmartThings/tree/master/smartapps/influxdb-logger
 *  Original Author: David Lomas (codersaur)
 *  Previous Author: Joshua Marker (tooluser)
 *  Hubitat Elevation version maintained by HubitatCommunity (https://github.com/HubitatCommunity/InfluxDB-Logger)
 *
 *  License:
 *   Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 *   in compliance with the License. You may obtain a copy of the License at:
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *   Unless required by applicable law or agreed to in writing, software distributed under the License is distributed
 *   on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License
 *   for the specific language governing permissions and limitations under the License.
 *
 *   Modifcation History
 *   Date       Name            Change
 *   2019-02-02 Dan Ogorchock   Use asynchttpPost() instead of httpPost() call
 *   2019-09-09 Caleb Morse     Support deferring writes and doing bulk writes to influxdb
 *   2022-06-20 Denny Page      Remove nested sections for device selection.
 *   2023-01-08 Denny Page      Address whitespace related lint issues. No functional changes.
 *   2023-01-09 Craig King      Added InfluxDb2.x support.
 *   2023-01-12 Denny Page      Automatic migration of Influx 1.x settings.
 *   2023-01-15 Denny Page      Clean up various things:
 *                              Remove Group ID/Name which are not supported on Hubitat.
 *                              Remove Location ID and Hub ID which are not supported on Hubitat (always 1).
 *                              Remove blocks of commented out code.
 *                              Don't set page sections hidden to false where hideable is false.
 *                              Remove state.queuedData.
 *   2023-01-22 PJ              Add filterEvents option for subscribe.
 *                              Fix event timestamps.
 *   2023-01-23 Denny Page      Allow multiple instances of the application to be installed.
 *                              NB: This requires Hubitat 2.2.9 or above.
 *   2023-01-25 Craig King      Updated Button selection to valid capability for Hubitat
 *   2023-02-16 PJ              Add error message to log for http response >= 400
 *                              Allow ssl cert verification to be disabled (self signed certificates)
 *   2023-02-26 Denny Page      Cleanup and rationalize UI
 *                              Use time since first data value to trigger post rather than periodic timer
 *                              Only create a keep alive event (softpoll) when no real event has been seen
 *                              Cleanup and rationalize logging
 *                              Further code cleanup
 *   2023-02-28 Denny Page      Retry failed posts
 *                              Enhance post logging
 *                              Allow Hub Name and Location tags to be disabled for device events
 *                              Further code cleanup
 *   2023-03-04 Denny Page      Clean up event processing code
 *                              Fix button event handling
 *                              Fix thermostat fan mode event handling
 *                              Fix threeAxis event encoding
 *                              Add device event handling for filters, gas detectors, power source
 *                              Remove handling for non-existent device capabilities
 *                              Move unnecessary info messages to debug
 *                              Disable debug logging of post data which drives hubs into the ground
 *                              Provide info logging of event data to replace post data logging
 *                              Allow backlog to be set as low as 1, allowing bad records to be cleared
 *   2023-03-12 Denny Page      Use a unified device type / attribute map (deviceTypeMap)
 *                              Unify advanced and non-advanced device selection processing
 *                              Move device event encoding out to a separate function
 *                              Enhance queueToInfluxDb to accept a list of events
 *                              Complete rewrite of softpoll (take advantage of queueToInfluxDb lists)
 *                              Remove unnecessary state variables
 *                              Don't re-schedule batch post based on batch size, wait for existing timer
 *                              Improve backlog warnings
 *                              Lower backlog limits to prevent issues with app database size
 *                              Normalize Hub information logging
 *   2023-03-14 Denny Page      If post of size one fails, log the actual failed record
 *                              Ignore momentary attributes for keep alive
 *                              Display full uri in config page for convenience
 *   2023-03-15 Denny Page      Always treat valid numbers (such as buttons) as numeric values for InfluxDB
 *   2023-03-16 Denny Page      Fix issue of quotes surrounding hub name
 *                              Fix issue of invalid three axis values being posted as a string
 *   2023-03-18 Denny Page      Fix valve attribute
 *                              Clean up logging
 *   2023-04-24 Denny Page      Don't send null units to InfluxDB
 *   2023-10-26 Denny Page      Add support for publishing queue length as a hub variable
 *                              Add support for publishing hub variable events (idea from Scott Chen)
 *   2023-11-14 Denny Page      Remove default values for Influx Version and Authorization Type
 *   2023-11-17 Denny Page      Add warning about special characters in Database, Org and Bucket names
 *   2024-03-17 Denny Page      Add failsafe call to writeQueuedDataToInfluxDb when new events are queued
 *                              Remove old migration items
 *   2025-03-13 Denny Page      When debugging, log individual fields of device and variable events
 *   2025-04-30 Denny Page      Clarify InfluxDB Version as referring to Write Protocol Version
 *   2025-08-30 Denny Page      Address softpoll issue with boolean system variables
 *   2025-12-21 Denny Page      Lower default values
 *   2026-03-17 Denny Page      Add InfluxDB V3 support (Thanks to mavrrick58)
 *   2026-04-03 Denny Page      Add Integrations menu support
 *****************************************************************************************************************/

definition(
    name: "InfluxDB Logger",
    namespace: "nowhereville",
    author: "Hubitat Community",
    description: "Log device states to InfluxDB",
    category: "Utility",
    importUrl: "https://raw.githubusercontent.com/iamtrep/InfluxDB-Logger/spool/influxdb-logger.groovy",
    iconUrl: "",
    iconX2Url: "",
    iconX3Url: "",
    menu: "Integrations",
    singleThreaded: true
)

import groovy.transform.Field
import java.security.MessageDigest

// Device type list
@Field static final Map<String,Map> deviceTypeMap = [
    'accelerometers': [ title: 'Accelerometers', capability: 'accelerationSensor', attributes: ['acceleration'] ],
    'alarms': [ title: 'Alarms', capability: 'alarm', attributes: ['alarm'] ],
    'batteries': [ title: 'Batteries', capability: 'battery', attributes: ['battery'] ],
    'beacons': [ title: 'Beacons', capability: 'beacon', attributes: ['presence'] ],
    'buttons': [ title: 'Buttons', capability: 'pushableButton', attributes: ['pushed', 'doubleTapped', 'held', 'released'] ],
    'cos': [ title: 'Carbon Monoxide Detectors', capability: 'carbonMonoxideDetector', attributes: ['carbonMonoxide'] ],
    'co2s': [ title: 'Carbon Dioxide Detectors', capability: 'carbonDioxideMeasurement', attributes: ['carbonDioxide'] ],
    'colors': [ title: 'Color Controllers', capability: 'colorControl', attributes: ['hue', 'saturation', 'color'] ],
    'consumables': [ title: 'Consumables', capability: 'consumable', attributes: ['consumableStatus'] ],
    'contacts': [ title: 'Contact Sensors', capability: 'contactSensor', attributes: ['contact'] ],
    'currentMeters': [ title: 'Current Meters', capability: 'currentMeter', attributes: ['amperage'] ],
    'doorsControllers': [ title: 'Door Controllers', capability: 'doorControl', attributes: ['door'] ],
    'energyMeters': [ title: 'Energy Meters', capability: 'energyMeter', attributes: ['energy'] ],
    'filters': [ title: 'Filters', capability: 'filterStatus', attributes: ['filterStatus'] ],
    'gasDetectors': [ title: 'Gas Detectors', capability: 'gasDetector', attributes: ['naturalGas'] ],
    'humidities': [ title: 'Humidity Meters', capability: 'relativeHumidityMeasurement', attributes: ['humidity'] ],
    'illuminances': [ title: 'Illuminance Meters', capability: 'illuminanceMeasurement', attributes: ['illuminance'] ],
    'liquidFlowMeters': [ title: 'Liquid Flow Meters', capability: 'liquidFlowRate', attributes: ['rate'] ],
    'locks': [ title: 'Locks', capability: 'lock', attributes: ['lock'] ],
    'motions': [ title: 'Motion Sensors', capability: 'motionSensor', attributes: ['motion'] ],
    'musicPlayers': [ title: 'Music Players', capability: 'musicPlayer', attributes: ['status', 'level', 'trackDescription', 'trackData', 'mute'] ],
    'peds': [ title: 'Pedometers', capability: 'stepSensor', attributes: ['steps', 'goal'] ],
    'phMeters': [ title: 'pH Meters', capability: 'pHMeasurement', attributes: ['pH'] ],
    'powerMeters': [ title: 'Power Meters', capability: 'powerMeter', attributes: ['power'] ],
    'powerSources': [ title: 'Power Sources', capability: 'powerSource', attributes: ['powerSource'] ],
    'presences': [ title: 'Presence Sensors', capability: 'presenceSensor', attributes: ['presence'] ],
    'pressures': [ title: 'Pressure Sensors', capability: 'pressureMeasurement', attributes: ['pressure'] ],
    'shockSensors': [ title: 'Shock Sensors', capability: 'shockSensor', attributes: ['shock'] ],
    'signalStrengthMeters': [ title: 'Signal Strength Meters', capability: 'signalStrength', attributes: ['lqi', 'rssi'] ],
    'sleepSensors': [ title: 'Sleep Sensors', capability: 'sleepSensor', attributes: ['sleeping'] ],
    'smokeDetectors': [ title: 'Smoke Detectors', capability: 'smokeDetector', attributes: ['smoke'] ],
    'soundSensors': [ title: 'Sound Sensors', capability: 'soundSensor', attributes: ['sound'] ],
    'spls': [ title: 'Sound Pressure Level Sensors', capability: 'soundPressureLevel', attributes: ['soundPressureLevel'] ],
    'switches': [ title: 'Switches', capability: 'switch', attributes: ['switch'] ],
    'switchLevels': [ title: 'Switch Levels', capability: 'switchLevel', attributes: ['level'] ],
    'tamperAlerts': [ title: 'Tamper Alerts', capability: 'tamperAlert', attributes: ['tamper'] ],
    'temperatures': [ title: 'Temperature Sensors', capability: 'temperatureMeasurement', attributes: ['temperature'] ],
    'thermostats': [ title: 'Thermostats', capability: 'thermostat', attributes: ['temperature', 'heatingSetpoint', 'coolingSetpoint', 'thermostatSetpoint', 'thermostatMode', 'thermostatFanMode', 'thermostatOperatingState', 'thermostatSetpointMode', 'scheduledSetpoint'] ],
    'threeAxis': [ title: 'Three-axis (Orientation) Sensors', capability: 'threeAxis', attributes: ['threeAxis'] ],
    'touchs': [ title: 'Touch Sensors', capability: 'touchSensor', attributes: ['touch'] ],
    'uvs': [ title: 'UV Sensors', capability: 'ultravioletIndex', attributes: ['ultravioletIndex'] ],
    'valves': [ title: 'Valves', capability: 'valve', attributes: ['valve'] ],
    'volts': [ title: 'Voltage Meters', capability: 'voltageMeasurement', attributes: ['voltage'] ],
    'waterSensors': [ title: 'Water Sensors', capability: 'waterSensor', attributes: ['water'] ],
    'windowShades': [ title: 'Window Shades', capability: 'windowShade', attributes: ['windowShade'] ]
]

// Momentary attributes that should be ignored for keep alive
@Field static final List<String> momentaryAttributes = [
    'pushed', 'doubleTapped', 'held', 'released'
]

@Field static final Map<Integer,String> logOptions = [
    0 : "None",
    1 : "Error",
    2 : "Warning",
    3 : "Info",
    4 : "Debug"
]
@Field static final Integer logNone  = 0
@Field static final Integer logError = 1
@Field static final Integer logWarn  = 2
@Field static final Integer logInfo  = 3
@Field static final Integer logDebug = 4

@Field static final Integer RETRY_MIN_SECONDS = 60
@Field static final Integer RETRY_MAX_SECONDS = 900
@Field static final Integer RETRY_AFTER_MAX_SECONDS = 3600
@Field static final Integer SPOOL_REPLAY_SECONDS = 30
@Field static final Integer SPOOL_THRESHOLD_DEFAULT = 300
@Field static final Integer SPOOL_SEGMENT_DEFAULT = 250
@Field static final Integer SPOOL_MAX_MB_DEFAULT = 64
@Field static final Integer CONTROL_AUTO_RESUME_HOURS = 24
@Field static final Long STATUS_INTERVAL_MS = 300000L
@Field static final Long STATUS_SLACK_MS = 30000L
@Field static final String CONTROL_DRIVER = "InfluxDB Logger Control"

preferences {
    page(name: "setupMain")
    page(name: "connectionPage")
}

def setupMain() {
    dynamicPage(name: "setupMain", title: "<h2>InfluxDB Logger</h2>", install: true, uninstall: true) {
        section("<h3>\nGeneral Settings:</h3>") {
            input(
                "appName",
                "text",
                title: "Application Name",
                multiple: false,
                required: true,
                submitOnChange: true,
                defaultValue: app.getLabel()
            )
            input(
                name: "configLoggingLevelIDE",
                title: "System log level - messages with this level and higher will be sent to the system log",
                type: "enum",
                options: logOptions,
                defaultValue: "${logWarn}",
                required: false
            )
        }

        section("\n<h3>InfluxDB Settings:</h3>") {
            href(
                name: "href",
                title: "InfluxDB connection",
                description: prefDatabaseHost == null ? "Configure database connection parameters" : uriString(),
                required: true,
                page: "connectionPage"
            )
            input(
                name: "prefBatchTimeLimit",
                title: "Batch time limit - maximum number of seconds before writing a batch to InfluxDB (range 1-300)",
                type: "number",
                range: "1..300",
                defaultValue: "15",
                required: true
            )
            input(
                name: "prefBatchSizeLimit",
                title: "Batch size limit - maximum number of events in a batch to InfluxDB (range 1-250)",
                type: "number",
                range: "1..250",
                defaultValue: "50",
                required: true
            )
            input(
                name: "prefBacklogLimit",
                title: "Backlog size limit - maximum number of queued events before dropping failed posts (range 1-5000)",
                type: "number",
                range: "1..5000",
                defaultValue: "500",
                required: true
            )
            input(
                name: "prefQueueSizeVariable",
                title: "Record InfluxDB backlog size in hub variable (optional, off by default)",
                type: "enum",
                required: false,
                options: getGlobalVarsByType("integer").keySet().sort(){ it.capitalize() }
            )
            paragraph "Notes: Queue size variable must be type integer (Number), and is updated following each post to InfluxDB."
        }

        section("\n<h3>Event Handling:</h3>") {
            input(
                // NB: Called prefSoftPollingInterval for backward compatibility with prior versions
                name: "prefSoftPollingInterval",
                title: "Post keep alive events (aka softpoll) - check every softpoll interval and re-post last value if a new event has not occurred in this time",
                type: "enum",
                options: [
                    "0" : "disabled",
                    "1" : "1 minute (not recommended)",
                    "5" : "5 minutes",
                    "10" : "10 minutes",
                    "15" : "15 minutes",
                    "30" : "30 minutes",
                    "60" : "60 minutes",
                    "180" : "3 hours"
                ],
                defaultValue: "15",
                submitOnChange: true,
                required: true
            )
            if (prefSoftPollingInterval?.toInteger()) {
                input(
                    "prefPostHubInfo",
                    "bool",
                    title: "Post Hub information (IP, firmware, uptime, mode, sunrise/sunset) to InfluxDB",
                    defaultValue: false
                )
            }
            input(
                "includeHubInfo",
                "bool",
                title: "Include Hub Name as a tag for events",
                defaultValue: true
            )
            input(
                "filterEvents",
                "bool",
                title: "Only post device events to InfluxDB when the data value changes",
                defaultValue: true
            )
        }

        section("\n<h3>Outage Buffering:</h3>") {
            input(
                "prefSpoolEnabled",
                "bool",
                title: "Spool events to File Manager when the queue grows, so an outage loses no data and doesn't slow the hub",
                defaultValue: false,
                submitOnChange: true
            )
            if (prefSpoolEnabled) {
                input(
                    "prefSpoolThreshold",
                    "number",
                    title: "Queue size that triggers spooling (events)",
                    defaultValue: SPOOL_THRESHOLD_DEFAULT,
                    range: "50..1000"
                )
                input(
                    "prefSpoolSegmentLines",
                    "number",
                    title: "Events per spool file",
                    defaultValue: SPOOL_SEGMENT_DEFAULT,
                    range: "25..1000"
                )
                input(
                    "prefSpoolMaxMB",
                    "number",
                    title: "Maximum spool size (MB) - past this the oldest events are dropped",
                    defaultValue: SPOOL_MAX_MB_DEFAULT,
                    range: "1..256"
                )
                if (state.spoolTail != null) {
                    paragraph "Spool: ${spooledEvents()} events waiting, ${state.eventsDropped ?: 0} dropped, ${state.eventsRejected ?: 0} rejected, ${state.spoolBadSegments ?: 0} files skipped"
                }
            }
        }

        section("\n<h3>Logging Controls:</h3>", hideable: true, hidden: true) {
            input(
                "prefControlDevice",
                "bool",
                title: "Create a control device with hold and stop commands and status (needs the ${CONTROL_DRIVER} driver)",
                defaultValue: false
            )
            input(
                "prefControlAutoResumeHours",
                "number",
                title: "End a hold or stop made from the control device after this many hours (0 for never)",
                defaultValue: CONTROL_AUTO_RESUME_HOURS,
                range: "0..720"
            )
            if (prefSpoolEnabled) {
                paragraph "Hold posting: events are kept on disk and delivered when it ends"
                input("holdWhenOn", "capability.switch", title: "Hold posting while any of these is on", multiple: true, required: false)
                input("holdWhenOff", "capability.switch", title: "Hold posting while any of these is off", multiple: true, required: false)
            }
            paragraph "Stop capture: new events are dropped"
            input("stopCaptureWhenOn", "capability.switch", title: "Stop capture while any of these is on", multiple: true, required: false)
            input("stopCaptureWhenOff", "capability.switch", title: "Stop capture while any of these is off", multiple: true, required: false)
        }

        section("Devices To Monitor:", hideable:true, hidden:false) {
            input(
                "accessAllAttributes",
                "bool",
                title: "Advanced attribute selection?",
                defaultValue: false,
                submitOnChange: true
            )
            if (accessAllAttributes) {
                input(
                    name: "allDevices",
                    type: "capability.*",
                    title: "Selected Devices",
                    multiple: true,
                    required: false,
                    submitOnChange: true
                )
                settings.allDevices.each { device ->
                    deviceId = device.getId()
                    attrList = device.getSupportedAttributes().unique()
                    if (attrList) {
                        options = []
                        attrList.each { attr ->
                            options.add("${attr}")
                        }
                        input(
                            name:"attrForDev${deviceId}",
                            type: "enum",
                            title: "$device",
                            options: options.sort(),
                            multiple: true,
                            required: false,
                            submitOnChange: true )
                    }
                }
            }
            else {
                deviceTypeMap.each { name, entry ->
                    input(
                        "${name}",
                        "capability.${entry.capability}",
                        title: "${entry.title}",
                        multiple: true,
                        required: false
                    )
                }
            }
        }

        section("Variables To Monitor:", hideable:true, hidden:false) {
            List vars = []
            getAllGlobalVars().each {
                // The format of datetime variables is a bit of a show, making
                // them very difficult to normalize. Also, datetime values are
                // of limited value for time series data, so they are excluded.
                switch (it.value.type) {
                    case 'integer':
                    case 'bigdecimal':
                    case 'boolean':
                    case 'string':
                        vars += it.key
                        break
                }
            }
            input(
                "variableList",
                "enum",
                title: "Selected Variables (datetime variables are not supported)",
                multiple: true,
                required: false,
                submitOnChange: true,
                options: vars.sort(){ it.capitalize() }
            )
        }
    }
}

def connectionPage() {
    dynamicPage(name: "connectionPage", title: "Connection Properties", install: false, uninstall: false) {
        section {
            input(
                "prefDatabaseTls",
                "bool",
                title: "Use TLS?",
                defaultValue: false,
                submitOnChange: true
            )
            if (prefDatabaseTls) {
                input(
                    "prefIgnoreSSLIssues",
                    "bool",
                    title: "Ignore SSL cert verification issues",
                    defaultValue: false
                )
            }
            input(
                "prefDatabaseHost",
                "text",
                title: "Host",
                defaultValue: "",
                required: true
            )
            input(
                "prefDatabasePort",
                "text",
                title: "Port",
                defaultValue: prefDatabaseTls ? "443" : "8086",
                required: false
            )
            input(
                name: "prefInfluxVer",
                title: "Influx Write Protocol Version",
                type: "enum",
                options: [
                    "1" : "v1",
                    "2" : "v2",
                    "3" : "v3"
                ],
                required: true,
                submitOnChange: true
            )
            if (prefInfluxVer == "1") {
                input(
                    "prefDatabaseName",
                    "text",
                    title: "Database Name",
                    defaultValue: "Hubitat",
                    required: true
                )
                paragraph "Do not use special characters (including spaces) in Database Names"
            }
            else if (prefInfluxVer == "2") {
                input(
                    "prefOrg",
                    "text",
                    title: "Org",
                    defaultValue: "",
                    required: true
                )
                input(
                    "prefBucket",
                    "text",
                    title: "Bucket",
                    defaultValue: "",
                    required: true
                )
                paragraph "Do not use special characters (including spaces) in Org or Bucket Names"
            }
            else if (prefInfluxVer == "3") {
                input(
                    "prefDatabaseName",
                    "text",
                    title: "Database Name",
                    defaultValue: "Hubitat",
                    required: true
                )
                paragraph "Do not use special characters (including spaces) in Database Names"
            }
            input(
                name: "prefAuthType",
                title: "Authorization Type",
                type: "enum",
                options: [
                    "none" : "None",
                    "basic" : "Username / Password",
                    "token" : "Token"
                ],
                required: true,
                submitOnChange: true
            )
            if (prefAuthType == "basic") {
                input(
                    "prefDatabaseUser",
                    "text",
                    title: "Username",
                    defaultValue: "",
                    required: true
                )
                input(
                    "prefDatabasePass",
                    "text",
                    title: "Password",
                    defaultValue: "",
                    required: true
                )
            }
            else if (prefAuthType == "token") {
                input(
                    "prefDatabaseToken",
                    "text",
                    title: "Token",
                    required: true
                )
            }
        }
    }
}

/**
 *  installed()
 *
 *  Runs when the app is first installed.
 **/
void installed() {
    state.installedAt = now()
    state.loggerQueue = []
    state.postCount = 0
    updated()
    log.info "${app.label}: Installed"
}

/**
 *  uninstalled()
 *
 *  Runs when the app is uninstalled.
 **/
void uninstalled() {
    deleteSpool()
    log.info "${app.label}: Uninstalled"
}

/**
 *  updated()
 *
 *  Runs when app settings are changed.
 **/
void updated() {
    // Update application name
    app.updateLabel(settings.appName)
    logger("${app.label}: Updated", logInfo)

    // Database config:
    setupDB()

    // Clear out any prior subscriptions
    unsubscribe()
    removeAllInUseGlobalVar()

    // Register use and create subscriptions for variables
    if (prefQueueSizeVariable) {
        logger("Queue size available in variable ${prefQueueSizeVariable}", logInfo)
        addInUseGlobalVar(prefQueueSizeVariable)
    }
    variableList.each { variable ->
        logger("Subscribing to variable ${variable}", logInfo)
        subscribe(location, "variable:${variable}", "handleVariableEvent")
        addInUseGlobalVar(variable)
    }

    // Create device subscriptions
    Map<String,List> deviceAttrMap = getDeviceAttrMap()
    deviceAttrMap.each { device, attrList ->
        attrList.each { attr ->
            logger("Subscribing to ${device}: ${attr}", logInfo)
            subscribe(device, attr, handleEvent, ["filterEvents": filterEvents])
        }
    }

    // Subscribe to system start
    subscribe(location, "systemStart", hubRestartHandler)

    // Subscribe to mode events if requested
    if (prefPostHubInfo) {
        subscribe(location, "mode", handleModeEvent)
    }

    // Clear out any prior schedules
    unschedule()

    // Set up softpoll if requested
    // NB: This is called softPoll to maintain backward compatibility wirh prior versions
    state.softPollingInterval = settings.prefSoftPollingInterval.toInteger()
    switch (state.softPollingInterval) {
        case 1:
            runEvery1Minute(softPoll)
            break
        case 5:
            runEvery5Minutes(softPoll)
            break
        case 10:
            runEvery10Minutes(softPoll)
            break
        case 15:
            runEvery15Minutes(softPoll)
            break
        case 30:
            runEvery30Minutes(softPoll)
            break
        case 60:
            runEvery1Hour(softPoll)
            break
        case 180:
            runEvery3Hours(softPoll)
            break
    }

    // Find any spooled events, and keep watch while there may be some
    reconcileSpool()
    syncControlDevice()
    ["holdWhenOn", "holdWhenOff", "stopCaptureWhenOn", "stopCaptureWhenOff"].each { name ->
        if (settings[name]) {
            subscribe(settings[name], "switch", controlSwitchHandler)
        }
    }
    refreshControls()
    if (settings.prefSpoolEnabled || spoolPending() || controlsInUse()) {
        runEvery5Minutes(spoolWatchdog)
    }

    // Flush any pending batch
    runIn(1, writeQueuedDataToInfluxDb)
}

/**
 *  getDeviceAttrMap()
 *
 *  Build a device attribute map.
 *
 * If using attribute selection, a device will appear only once in the array, with one or more attributes.
 * If using capability selection, a device may appear multiple times in the array, each time with a single attribue.
 **/
private Map<String,List> getDeviceAttrMap() {
    deviceAttrMap = [:]

    if (settings.accessAllAttributes) {
        settings.allDevices.each { device ->
            deviceId = device.getId()
            deviceAttrMap[device] = settings["attrForDev${deviceId}"]
        }
    }
    else {
        deviceTypeMap.each { name, entry ->
            deviceList = settings."${name}"
            if (deviceList) {
                deviceList.each { device ->
                    deviceAttrMap[device] = entry.attributes
                }
            }
        }
    }

    return deviceAttrMap
}

/**
 * hubRestartHandler()
 *
 * Handle hub restarts.
**/
void hubRestartHandler(evt) {
    if (prefPostHubInfo) {
        handleModeEvent(null)
    }

    reconcileSpool()
    refreshControls()

    if (state.loggerQueue.size()) {
        runIn(60, writeQueuedDataToInfluxDb)
    }
    if (spoolPending()) {
        runIn(RETRY_MIN_SECONDS + SPOOL_REPLAY_SECONDS, replaySpool)
    }
}

/**
 *  encodeVariableEvent(evt)
 *
 *  Builds data to send to InfluxDB for variable events.
 **/
private String encodeVariableEvent(evt) {
    //
    // Variables are strongly typed, so no guessing is required.
    //
    // Variable types are mapped to InfluxDB types as follows:
    //   Number    ->   Integer
    //   Decimal   ->   Float
    //   String    ->   String
    //   Boolean   ->   Boolean
    //   DateTime       <not supported>

    String name = evt.name - 'variable:'
    def variable = getGlobalVar(name)
    String type = variable.type
    String value

    // Determine the value
    // NB: value must be escaped here if necessary
    switch (type) {
        case 'integer':
            value = "${evt.value}i"
            break
        case 'bigdecimal':
            value = "${evt.value}"
            break
        case 'boolean':
            value = evt.value.toString() == 'true' ? 'T' : 'F'
            break
        case 'string':
            value = '"' + escapeStringForInfluxDB(evt.value) + '"'
            break
    }

    // Set up the measurement and variable name
    String variableName = escapeStringForInfluxDB(name)
    String data = "${type}Variable,variableName=${variableName}"

    // Add hub name (location) tag if requested
    if (settings.includeHubInfo == null || settings.includeHubInfo) {
        String hubName = escapeStringForInfluxDB(location.name)
        data += ",hubName=${hubName}"
    }

    // Add the value
    data += " value=${value}"

    // Add the event timestamp
    long eventTimestamp = evt.unixTime * 1e6 // milliseconds to nanoseconds
    data += " ${eventTimestamp}"

    return(data)
}

/**
 *  encodeDeviceEvent(evt)
 *
 *  Builds data to send to InfluxDB for device events.
 *   - Escapes and quotes string values.
 *   - Calculates logical binary values where string values can be
 *     represented as binary values (e.g. contact: closed = 1, open = 0)
 **/
private String encodeDeviceEvent(evt) {
    //
    // This switch handles special processing for various events types
    //
    // Entries in the switch may optionally set the unit, value, or valueBinary fields.
    // Any fields set in the switch are "final" and do not receive further processing,
    // so all field assignments must be escaped as necessary.
    //
    // If not set in the switch, the unit and value fields will be defaulted as follows:
    //
    //   Unit:   If valueBinary has been set in the switch, the unit tag will be the
    //           will be set to the name of the event (evt.name). Otherwise, the unit
    //           tag will be set to the unit of the event (evt.unit). Both will be
    //           escaped.
    //   Value:  If the value in the event (evt.value) is a valid number, the value
    //           will be InfluxDB's default numeric type (float). Othersie, the value
    //           will be escaped and inclosed in double quotes as a string.
    //
    //   NB: While valueBinary is actuall a true/false Boolean, it is inserted into
    //       InfluxDB as an integer for backward compatibility reasons.
    //
    String unit = ''
    String value = ''
    String valueBinary = ''
    switch (evt.name) {
        case 'acceleration':
            // binary value: active = 1, <any other value> = 0
            valueBinary = (evt.value == 'active') ? '1i' : '0i'
            break
        case 'alarm':
            // binary value: <any other value> = 1, off = 0
            valueBinary = (evt.value == 'off') ? '0i' : '1i'
            break
        case 'carbonMonoxide':
            // binary value: detected = 1, <any other value> = 0
            valueBinary = (evt.value == 'detected') ? '1i' : '0i'
            break
        case 'consumableStatus':
            // binary value: good = 1, <any other value> = 0
            valueBinary = (evt.value == 'good') ? '1i' : '0i'
            break
        case 'contact':
            // binary value: closed = 1, <any other value> = 0
            valueBinary = (evt.value == 'closed') ? '1i' : '0i'
            break
        case 'door':
            // binary value: closed = 1, <any other value> = 0
            valueBinary = (evt.value == 'closed') ? '1i' : '0i'
            break
        case 'filterStatus':
            // binary value: normal = 1, <any other value> = 0
            valueBinary = (evt.value == 'normal') ? '1i' : '0i'
            break
        case 'lock':
            // binary value: locked = 1, <any other value> = 0
            valueBinary = (evt.value == 'locked') ? '1i' : '0i'
            break
        case 'motion':
            // binary value: active = 1, <any other value> = 0
            valueBinary = (evt.value == 'active') ? '1i' : '0i'
            break
        case 'mute':
            // binary value: muted = 1, <any other value> = 0
            valueBinary = (evt.value == 'muted') ? '1i' : '0i'
            break
        case 'naturalGas':
            // binary value: detected = 1, <any other value> = 0
            valueBinary = (evt.value == 'detected') ? '1i' : '0i'
            break
        case 'powerSource':
            // binary value: mains = 1, <any other value> = 0
            valueBinary = (evt.value == 'mains') ? '1i' : '0i'
            break
        case 'presence':
            // binary value: present = 1, <any other value> = 0
            valueBinary = (evt.value == 'present') ? '1i' : '0i'
            break
        case 'shock':
            // binary value: detected = 1, <any other value> = 0
            valueBinary = (evt.value == 'detected') ? '1i' : '0i'
            break
        case 'sleeping':
            // binary value: sleeping = 1, <any other value> = 0
            valueBinary = (evt.value == 'sleeping') ? '1i' : '0i'
            break
        case 'smoke':
            // binary value: detected = 1, <any other value> = 0
            valueBinary = (evt.value == 'detected') ? '1i' : '0i'
            break
        case 'sound':
            // binary value: detected = 1, <any other value> = 0
            valueBinary = (evt.value == 'detected') ? '1i' : '0i'
            break
        case 'switch':
            // binary value: on = 1, <any other value> = 0
            valueBinary = (evt.value == 'on') ? '1i' : '0i'
            break
        case 'tamper':
            // binary value: detected = 1, <any other value> = 0
            valueBinary = (evt.value == 'detected') ? '1i' : '0i'
            break
        case 'thermostatMode':
            // binary value: <any other value> = 1, off = 0
            valueBinary = (evt.value == 'off') ? '0i' : '1i'
            break
        case 'thermostatFanMode':
            // binary value: <any other value> = 1, auto = 0
            valueBinary = (evt.value == 'auto') ? '0i' : '1i'
            break
        case 'thermostatOperatingState':
            // binary value: heating or cooling = 1, <any other value> = 0
            valueBinary = (evt.value == 'heating' || evt.value == 'cooling') ? '1i' : '0i'
            break
        case 'thermostatSetpointMode':
            // binary value: followSchedule = 0, <any other value> = 1
            valueBinary = (evt.value == 'followSchedule') ? '0i' : '1i'
            break
        case 'threeAxis':
            // threeAxis: Format to x,y,z values
            unit = evt.name
            try {
                /* groovylint-disable-next-line UnusedVariable, VariableName */
                def (_,x,y,z) = (evt.value =~ /^\[x:(-?[0-9]{1,3}),y:(-?[0-9]{1,3}),z:(-?[0-9]{1,3})\]$/)[0]
                value = "valueX=${x}i,valueY=${y}i,valueZ=${z}i" // values are integers
            }
            catch (e) {
                value = "valueX=0i,valueY=0i,valueZ=0i"
                logger("Invalid threeAxis format: ${evt.value}", logWarn)
            }
            break
        case 'touch':
            // binary value: touched = 1, <any other value> = 0
            valueBinary = (evt.value == 'touched') ? '1i' : '0i'
            break
        case 'valve':
            // binary value: open = 1, <any other value> = 0
            valueBinary = (evt.value == 'open') ? '1i' : '0i'
            break
        case 'water':
            // binary value: wet = 1, <any other value> = 0
            valueBinary = (evt.value == 'wet') ? '1i' : '0i'
            break
        case 'windowShade':
            // binary value: closed = 1, <any other value> = 0
            valueBinary = (evt.value == 'closed') ? '1i' : '0i'
            break

        // The Mysterious Case of The Button
        // binary value: released = 0, <any other value> = 1
        // Note that button attributes are excluded from softpoll
        case 'doubleTapped':
        case 'held':
        case 'pushed':
            unit = 'button'
            valueBinary = '1i'
            break
        case 'released':
            unit = 'button'
            valueBinary = '0i'
            break
    }

    // If a unit tag has not been assigned above, assign it from the event.
    if (!unit) {
        if (valueBinary) {
            // If a binary value was set, use the event name as the unit tag.
            unit = escapeStringForInfluxDB(evt.name)
        }
        else if (evt.unit) {
            // Otherwise, use the event unit if defined.
            unit = escapeStringForInfluxDB(evt.unit)
        }
    }

    // If a value has not been assigned above, assign it from the event value.
    if (!value) {
        if (evt.value.isNumber()) {
            // It's a number. Common numerical events such as carbonDioxide, power, energy,
            // humidity, level, temperature, ultravioletIndex, voltage, etc. are handled here.
            value = evt.value
        }
        else {
            // Everything else is a string.
            value = '"' + escapeStringForInfluxDB(evt.value) + '"'
        }
    }

    // Build the data string to send to InfluxDB:
    //  Format: <measurement>[,<tag_name>=<tag_value>] field=<field_value>
    //    If value is an integer, it must have a trailing "i"
    //    If value is a string, it must be enclosed in double quotes.
    String measurement = escapeStringForInfluxDB((evt.name))
    String deviceId = evt.deviceId
    String deviceName = escapeStringForInfluxDB(evt.displayName)
    String data = "${measurement},deviceName=${deviceName},deviceId=${deviceId}"

    // Add hub name (location) tag if requested
    if (settings.includeHubInfo == null || settings.includeHubInfo) {
        String hubName = escapeStringForInfluxDB(location.name)
        data += ",hubName=${hubName}"
    }

    // Add the unit and value(s)
    if (unit) {
        data += ",unit=${unit}"
    }
    if (value ==~ /^value.*/) {
        // Assignment has already been done above (e.g. threeAxis)
        data += " ${value}"
    }
    else {
        data += " value=${value}"
    }
    if (valueBinary) {
        data += ",valueBinary=${valueBinary}"
    }

    // Add the event timestamp
    long eventTimestamp = evt.unixTime * 1e6 // milliseconds to nanoseconds
    data += " ${eventTimestamp}"

    // Return the completed string
    return(data)
}

/**
 *  encodeHubInfo(evt)
 *
 *  Build a Hub Information record to send to InfluxDB.
 **/
private String encodeHubInfo(evt) {
    String hubName = escapeStringForInfluxDB(location.name)
    String localIP = escapeStringForInfluxDB(location.hub.localIP)
    String firmwareVersion = escapeStringForInfluxDB(location.hub.firmwareVersionString)
    String upTime = escapeStringForInfluxDB(location.hub.uptime.toString())
    String mode = escapeStringForInfluxDB(evt?.value ? evt.value : location.getMode())

    def times = getSunriseAndSunset()
    String sunriseTime = escapeStringForInfluxDB(times.sunrise.format("HH:mm", location.timeZone))
    String sunsetTime = escapeStringForInfluxDB(times.sunset.format("HH:mm", location.timeZone))

    Long eventTimestamp = (evt?.unixTime ? evt.unixTime : now()) * 1e6       // Time is in milliseconds, but InfluxDB expects nanoseconds

    String data = "_hubInfo,hubName=${hubName} localIP=\"${localIP}\",firmwareVersion=\"${firmwareVersion}\",upTime=\"${upTime}\",mode=\"${mode}\",sunriseTime=\"${sunriseTime}\",sunsetTime=\"${sunsetTime}\" ${eventTimestamp}"
    return data
}

/**
 *  handleVariableEvent(evt)
 *
 *  Handle variable events
 **/
void handleVariableEvent(evt) {
    if (state.captureStopped) {
        return
    }

    logger("Handle Variable Event: ${evt.name}, ${evt.value}", logDebug)

    // Encode the event
    data = encodeVariableEvent(evt)

    // Add event to the queue for InfluxDB
    queueToInfluxDb([data])
}

/**
 *  handleEvent(evt)
 *
 *  Handle device events
**/
void handleEvent(evt) {
    if (state.captureStopped) {
        return
    }

    logger("Handle Event: ${evt.displayName}, ${evt.name}, ${evt.unit}, ${evt.value}", logDebug)

    // Encode the event
    data = encodeDeviceEvent(evt)

    // Add event to the queue for InfluxDB
    queueToInfluxDb([data])
}

/**
 *  handleModeEvent(evt)
 *
 *  Log hub information when mode changes.
 **/
void handleModeEvent(evt) {
    if (state.captureStopped) {
        return
    }

    logger("Handle Mode Event: ${evt}", logDebug)

    // Encode the event
    data = encodeHubInfo(evt)

    // Add event to the queue for InfluxDB
    queueToInfluxDb([data])
}

/**
 *  softPoll()
 *
 *  Re-queues last value to InfluxDB unless an event has already been seen in the last softPollingInterval.
 *  Also calls LogSystemProperties().
 *
 *  NB: Function name softPoll must be kept for backward compatibility
 **/
void softPoll() {
    if (state.captureStopped) {
        return
    }

    logger("Keepalive check", logDebug)

    // Create the list
    Long timeNow = now()
    List<String> eventList = []

    // Generate variable records
    variableList.each { name ->
        logger("Keep alive for variable ${name}", logDebug)
        event = encodeVariableEvent([
            name: "variable:${name}",
            value: getGlobalVar(name).value,
            unixTime: timeNow
        ])
        eventList.add(event)
    }

    // Generate device records
    Map<String,List> deviceAttrMap = getDeviceAttrMap()
    deviceAttrMap.each { device, attrList ->
        attrList.each { attr ->
            if (momentaryAttributes.contains(attr)) {
                logger("Keep alive for device ${device}(${attr}) suppressed - momentary attribute", logDebug)
                return
            }
            if (device.latestState(attr)) {
                Integer activityMinutes = (timeNow - device.latestState(attr).date.time) / 60000
                if (activityMinutes > state.softPollingInterval) {
                    logger("Keep alive for device ${device}(${attr})", logDebug)
                    event = encodeDeviceEvent([
                        name: attr,
                        value: device.latestState(attr).value,
                        unit: device.latestState(attr).unit,
                        device: device,
                        deviceId: device.id,
                        displayName: device.displayName,
                        unixTime: timeNow
                    ])
                    eventList.add(event)
                }
                else {
                    logger("Keep alive for device ${device}(${attr}) unnecessary - last activity ${activityMinutes} minutes", logDebug)
                }
            }
            else {
                logger("Keep alive for device ${device}(${attr}) suppressed - last activity never", logDebug)
            }
        }
    }

    // Add a hub information record if requested
    if (settings.prefPostHubInfo) {
        eventList.add(encodeHubInfo(null))
    }

    // Queue the events
    queueToInfluxDb(eventList)
}

/**
 *  queueToInfluxDb()
 *
 *  Adds events to the InfluxDB queue.
 **/
private void queueToInfluxDb(List<String> eventList) {
    // Add the data to the queue
    priorLoggerQueueSize = state.loggerQueue.size()
    state.loggerQueue += eventList
    eventList.each { event ->
        logger("Queued event: ${event}", logInfo)
    }

    // Past the threshold the oldest events go to disk, which keeps the cost of each event bounded
    if (settings.prefSpoolEnabled && state.loggerQueue.size() > spoolThreshold()) {
        spillToSpool()
    }

    // If this is the first data in the batch, trigger the timer
    if (priorLoggerQueueSize == 0) {
        logger("Scheduling batch", logDebug)
        runIn(settings.prefBatchTimeLimit, writeQueuedDataToInfluxDb)
    }
    else if (priorLoggerQueueSize > settings.prefBacklogLimit + settings.prefBatchSizeLimit) {
        // Failsafe in case writeQueuedDataToInfluxDb timer chain has been broken
        writeQueuedDataToInfluxDb()
    }
}

/**
 *  writeQueuedDataToInfluxDb()
 *
 *  Posts data to InfluxDB queue.
 *
 *  NB: Function name writeQueuedDataToInfluxDb must be kept for backward compatibility
**/
void writeQueuedDataToInfluxDb() {
    Integer loggerQueueSize = state.loggerQueue.size()
    logger("Number of events queued for InfluxDB: ${loggerQueueSize}", logDebug)
    if (loggerQueueSize == 0 || state.postingHeld) {
        return
    }

    Integer postCount = state.postCount
    Long timeNow = now()
    if (postCount) {
        // A post is already running
        Long elapsed = timeNow - state.lastPost
        logger("Post of ${postCount} events already running (elapsed ${elapsed}ms)", logDebug)
        if (elapsed < 90000) {
            // Come back later
            runIn(30, writeQueuedDataToInfluxDb)
            return
        }

        // Failsafe in case handleInfluxResponse doesn't get called for some reason such as reboot
        logger("Post callback failsafe timeout", logDebug)
        state.postCount = 0

        if (loggerQueueSize > settings.prefBacklogLimit) {
            logger("Backlog of ${state.loggerQueue.size()} events exceeds limit of ${settings.prefBacklogLimit}: dropping ${postCount} events (failsafe)", logError)
            state.loggerQueue = state.loggerQueue.drop(postCount)
            state.eventsDropped = (state.eventsDropped ?: 0) + postCount
            queueGapRecord("backlogLimit", postCount)
            loggerQueueSize = state.loggerQueue.size()
        }
    }

    // If we have a backlog, log a warning
    if (loggerQueueSize > settings.prefBacklogLimit) {
        logger("Backlog of ${loggerQueueSize} events queued for InfluxDB", logWarn)
    }

    Integer batchLimit = state.postLimit ?: settings.prefBatchSizeLimit
    postCount = loggerQueueSize < batchLimit ? loggerQueueSize : batchLimit
    state.postCount = postCount
    state.lastPost = timeNow

    String data = state.loggerQueue.subList(0, postCount).toArray().join('\n')
    // Uncommenting the following line will eventually drive your hub into the ground. Don't do it.
    // logger("Posting data to InfluxDB: ${state.uri}, Data: [${data}]", logDebug)

    // Post it
    asynchttpPost('handleInfluxResponse', postParameters(data), [ postTime: timeNow ])
}

/**
 *  postParameters()
 *
 *  Build the parameters for a post of line protocol data.
 **/
private Map postParameters(String data) {
    return [
        uri: state.uri,
        requestContentType: 'application/json',
        contentType: 'application/json',
        headers: state.headers,
        ignoreSSLIssues: settings.prefIgnoreSSLIssues,
        timeout: 60,
        body: data
    ]
}

/**
 *  isRejected()
 *
 *  True when the server refused the content of a post, rather than failing to process it.
 **/
private Boolean isRejected(Integer status) {
    return status == 400 || status == 413 || status == 422
}

/**
 *  nextRetryDelay()
 *
 *  Seconds to wait before retrying a failed post. The delay only grows when the spool is on: without it the
 *  queue is trimmed by failed posts alone, so a longer delay would let the queue outgrow the backlog limit.
 *  The wait is a time, not a flag, so it always ends without needing a success to clear it.
 **/
private Integer nextRetryDelay(hubResponse) {
    if (!settings.prefSpoolEnabled) {
        return RETRY_MIN_SECONDS
    }

    Integer delay = state.retryDelay ? Math.min(state.retryDelay * 2, RETRY_MAX_SECONDS) : RETRY_MIN_SECONDS
    state.retryDelay = delay

    String retryAfter = hubResponse.headers?.get("Retry-After")?.value
    if (retryAfter?.isInteger()) {
        delay = Math.max(delay, Math.min(retryAfter.toInteger(), RETRY_AFTER_MAX_SECONDS))
    }

    state.retryUntil = now() + delay * 1000L
    return delay
}

private void clearRetry() {
    state.remove("retryDelay")
    state.remove("retryUntil")
}

/**
 *  handleInfluxResponse()
 *
 *  Handles response from post made in writeQueuedDataToInfluxDb().
 *
 *  NB: Function name handleInfluxResponse must be kept for backward compatibility
 **/
void handleInfluxResponse(hubResponse, closure) {
    Double elapsed = (closure) ? (now() - closure.postTime) / 1000 : 0

    // The hub holds a 429 or 503 for its Retry-After before resending, so a post given up on (failsafe) can still
    // answer. The head of the queue belongs to the newer post by then: this answer must not change it.
    if (closure?.postTime != null && state.lastPost != null && (closure.postTime as Long) != (state.lastPost as Long)) {
        logger("Ignoring the answer to a post given up on, sent ${elapsed} seconds ago - Status: ${hubResponse.status}", logWarn)
        return
    }
    Integer postCount = state.postCount
    Integer loggerQueueSize

    // Clear the prior post count
    state.postCount = 0

    if (hubResponse.status < 400) {
        logger("Post of ${postCount} events complete - elapsed time ${elapsed} seconds - Status: ${hubResponse.status}", logInfo)
        clearRetry()
        state.remove("postLimit")
        state.lastSuccess = now()
    }
    else {
        logger("Post of ${postCount} events failed - elapsed time ${elapsed} seconds - Status: ${hubResponse.status}, Error: ${hubResponse.errorMessage}, Headers: ${hubResponse.headers}", logWarn)
        if (postCount == 1) {
            logger("Failed record was: ${state.loggerQueue[0]}", logError)
        }

        loggerQueueSize = state.loggerQueue.size()
        if (isRejected(hubResponse.status)) {
            // The server refused the content, so retrying the same batch can never work.
            // Halve the batch until the bad line is alone, then drop only that line.
            if (postCount > 1) {
                state.postLimit = Math.max(1, (int) (postCount / 2))
                runIn(1, writeQueuedDataToInfluxDb)
                if (prefQueueSizeVariable) {
                    setGlobalVar(prefQueueSizeVariable, loggerQueueSize)
                }
                return
            }
            logger("Dropping record rejected by InfluxDB: ${state.loggerQueue[0]}", logError)
            state.eventsRejected = (state.eventsRejected ?: 0) + 1
        }
        else {
            if (loggerQueueSize <= settings.prefBacklogLimit) {
                if (loggerQueueSize > postCount) {
                    logger("Backlog of ${loggerQueueSize} events", logWarn)
                }

                // Try again later
                runIn(nextRetryDelay(hubResponse), writeQueuedDataToInfluxDb)
                publishStatus()

                // Update queue size variable if in use
                // NB: This is done after reschedule in case the variable update fails
                if (prefQueueSizeVariable) {
                    setGlobalVar(prefQueueSizeVariable, loggerQueueSize)
                }
                return
            }

            logger("Backlog of ${loggerQueueSize} events exceeds limit of ${settings.prefBacklogLimit}: dropping ${postCount} events", logError)
            state.eventsDropped = (state.eventsDropped ?: 0) + postCount
            queueGapRecord("backlogLimit", postCount)
        }
    }

    // Remove the post from the queue
    state.loggerQueue = state.loggerQueue.drop(postCount)
    loggerQueueSize = state.loggerQueue.size()

    // Go again?
    if (loggerQueueSize) {
        runInMillis(50, writeQueuedDataToInfluxDb)
    }

    // The server answered, so any spooled events can follow at their own pace
    if (hubResponse.status < 400 && spoolPending()) {
        runIn(SPOOL_REPLAY_SECONDS, replaySpool)
    }
    publishStatus()

    // Update queue size variable if in use
    // NB: This is done after reschedule in case the variable update fails
    if (prefQueueSizeVariable) {
        setGlobalVar(prefQueueSizeVariable, loggerQueueSize)
    }
}

/**
 *  Spool
 *
 *  During an outage the oldest queued events move to File Manager as write-once segments, so state stays
 *  small however long the outage lasts. Segments are numbered: spoolHead is the oldest not yet delivered,
 *  spoolTail the next to write, spoolOffset the lines of the head segment already delivered.
 *
 *  Every step may repeat after a crash, and none may lose data. InfluxDB overwrites a point with the same
 *  measurement, tags and timestamp, so delivering a line twice is harmless.
 **/
private Integer spoolThreshold() {
    return settings.prefSpoolThreshold ?: SPOOL_THRESHOLD_DEFAULT
}

private Integer spoolSegmentLines() {
    Integer lines = settings.prefSpoolSegmentLines ?: SPOOL_SEGMENT_DEFAULT
    return Math.max(1, Math.min(lines, spoolThreshold() - 1))
}

private Long spoolMaxBytes() {
    return (settings.prefSpoolMaxMB ?: SPOOL_MAX_MB_DEFAULT) * 1048576L
}

private Boolean spoolPending() {
    return (state.spoolHead ?: 0) != (state.spoolTail ?: 0)
}

private String spoolPrefix() {
    return "influx-spool-${app.id}-"
}

private String spoolFileName(Integer sequence) {
    return "${spoolPrefix()}${sequence}.lp"
}

private String sha256(byte[] bytes) {
    return MessageDigest.getInstance("SHA-256").digest(bytes).encodeHex().toString()
}

/**
 *  readSegment()
 *
 *  Read and verify a segment. Returns its lines and size, or null if it is missing or damaged.
 **/
private Map readSegment(Integer sequence) {
    byte[] bytes
    try {
        bytes = downloadHubFile(spoolFileName(sequence))
    }
    catch (e) {
        return null // Thrown or null for a missing file, depending on firmware
    }
    if (bytes == null) {
        return null
    }

    String text = new String(bytes, "UTF-8")
    Integer eol = text.indexOf("\n")
    if (eol < 0) {
        return null
    }
    Map header = [:]
    text.substring(0, eol).tokenize(" ").each { field ->
        Integer eq = field.indexOf("=")
        if (eq > 0) {
            header[field.substring(0, eq)] = field.substring(eq + 1)
        }
    }
    String body = text.substring(eol + 1)
    if (header.sha256 != sha256(body.getBytes("UTF-8"))) {
        return null
    }
    return [ lines: body.split("\n") as List, size: bytes.length ]
}

/**
 *  spillToSpool()
 *
 *  Move the oldest queued events to a new segment. The events leave the queue only after the segment has
 *  been read back and matches, so a failure at any point leaves them queued.
 **/
private void spillToSpool() {
    Integer inFlight = state.postCount ?: 0
    Integer lineCount = spoolSegmentLines()
    List queue = state.loggerQueue
    if (queue.size() < inFlight + lineCount) {
        return
    }

    Integer sequence = state.spoolTail ?: 0
    String body = queue.subList(inFlight, inFlight + lineCount).toArray().join('\n')
    String signature = sha256(body.getBytes("UTF-8"))
    byte[] fileBytes = "#influxspool v1 lines=${lineCount} sha256=${signature}\n${body}".getBytes("UTF-8")

    try {
        uploadHubFile(spoolFileName(sequence), fileBytes)
    }
    catch (e) {
        logger("Spool write failed, keeping events queued: ${e}", logError)
        state.spoolWriteFailures = (state.spoolWriteFailures ?: 0) + 1
        return
    }
    if (readSegment(sequence)?.lines?.size() != lineCount) {
        logger("Spool segment ${sequence} did not verify, keeping events queued", logError)
        state.spoolWriteFailures = (state.spoolWriteFailures ?: 0) + 1
        return
    }

    Boolean firstSegment = !spoolPending()
    Integer lines = spoolLines() + lineCount
    state.loggerQueue = queue.take(inFlight) + queue.drop(inFlight + lineCount)
    state.spoolTail = sequence + 1
    state.spoolBytes = (state.spoolBytes ?: 0) + fileBytes.length
    state.spoolLines = lines
    logger("Spooled ${lineCount} events to segment ${sequence}", logInfo)

    while (state.spoolBytes > spoolMaxBytes() && (state.spoolHead ?: 0) != sequence) {
        dropOldestSegment()
    }

    // The spool starting is worth telling at once; later segments wait for the regular status
    if (firstSegment) {
        publishStatus(true)
    }
}

/**
 *  dropOldestSegment()
 *
 *  The spool is full: give up the oldest segment and count what was lost.
 **/
private void dropOldestSegment() {
    Integer head = state.spoolHead ?: 0
    Map segment = readSegment(head)
    Integer lines = segment?.lines?.size() ?: spoolSegmentLines()
    Integer lost = lines - (state.spoolOffset ?: 0)
    logger("Spool is full: dropping ${lost} oldest events", logError)
    state.eventsDropped = (state.eventsDropped ?: 0) + lost
    queueGapRecord("spoolFull", lost)
    retireHead(segment?.size ?: 0, lines)
}

/**
 *  retireHead()
 *
 *  Delete the head segment and move on to the next one.
 **/
private void retireHead(Integer size, Integer lines) {
    Integer remaining = Math.max(0, spoolLines() - lines)
    deleteHubFile(spoolFileName(state.spoolHead ?: 0))
    state.spoolHead = (state.spoolHead ?: 0) + 1
    state.spoolOffset = 0
    state.spoolBytes = Math.max(0, (state.spoolBytes ?: 0) - size)
    state.spoolLines = spoolPending() ? remaining : 0
    state.remove("replayLimit")
}

/**
 *  spoolLines()
 *
 *  Lines in the segments not yet retired, kept as a running total because segments can differ in size when
 *  the setting changes. A spool without a total, from an older version or after lost state, is estimated.
 **/
private Integer spoolLines() {
    if (!spoolPending()) {
        return 0
    }
    if (state.spoolLines == null) {
        state.spoolLines = ((state.spoolTail ?: 0) - (state.spoolHead ?: 0)) * spoolSegmentLines()
    }
    return state.spoolLines
}

/**
 *  replaySpool()
 *
 *  Post the rest of the head segment. Live events go first, and replay runs at a fixed pace, so
 *  several loggers recovering together stay inside the server's write limits. The batch size doesn't
 *  apply: it caps live posts, and a segment is already a bounded post. A rejected post halves it.
 **/
void replaySpool() {
    if (!spoolPending() || state.postingHeld) {
        return
    }

    Long timeNow = now()
    if (state.postCount || (state.replayPost && timeNow - state.replayPost < 90000)) {
        runIn(SPOOL_REPLAY_SECONDS, replaySpool)
        return
    }
    if (state.retryUntil && timeNow + 1000 < state.retryUntil) {
        runIn(Math.ceil((state.retryUntil - timeNow) / 1000).intValue(), replaySpool)
        return
    }

    Integer head = state.spoolHead ?: 0
    Map segment = readSegment(head)
    if (segment == null) {
        logger("Spool segment ${head} is missing or damaged: skipping it", logError)
        state.spoolBadSegments = (state.spoolBadSegments ?: 0) + 1
        queueGapRecord("damagedSegment", 0)
        Integer remaining = Math.max(0, spoolLines() - spoolSegmentLines()) // Its own count can't be read
        state.spoolHead = head + 1
        state.spoolOffset = 0
        state.spoolLines = spoolPending() ? remaining : 0
        state.remove("replayLimit")
        if (spoolPending()) {
            runIn(1, replaySpool)
        }
        else {
            publishStatus(true)
        }
        return
    }

    Integer offset = state.spoolOffset ?: 0
    Integer limit = state.replayLimit ?: segment.lines.size()
    List lines = segment.lines.subList(offset, Math.min(offset + limit, segment.lines.size()))
    state.replayPost = timeNow
    asynchttpPost('handleReplayResponse', postParameters(lines.toArray().join('\n')),
        [ sequence: head, offset: offset, lineCount: lines.size(), segmentLines: segment.lines.size(), segmentSize: segment.size ])
}

/**
 *  handleReplayResponse()
 *
 *  Handles response from post made in replaySpool().
 **/
void handleReplayResponse(hubResponse, closure) {
    state.remove("replayPost")

    // The spool may have moved on while this post was running
    if (closure.sequence != (state.spoolHead ?: 0) || closure.offset != (state.spoolOffset ?: 0)) {
        runIn(SPOOL_REPLAY_SECONDS, replaySpool)
        return
    }

    Integer status = hubResponse.status
    if (status >= 400 && !isRejected(status)) {
        logger("Replay of ${closure.lineCount} spooled events failed - Status: ${status}, Error: ${hubResponse.errorMessage}", logWarn)
        runIn(nextRetryDelay(hubResponse), replaySpool)
        return
    }

    if (isRejected(status) && closure.lineCount > 1) {
        state.replayLimit = Math.max(1, (int) (closure.lineCount / 2))
        runIn(1, replaySpool)
        return
    }

    if (isRejected(status)) {
        logger("Dropping spooled record rejected by InfluxDB", logError)
        state.eventsRejected = (state.eventsRejected ?: 0) + 1
    }
    else {
        clearRetry()
        state.remove("replayLimit")
    }

    Integer delivered = closure.offset + closure.lineCount
    if (delivered >= closure.segmentLines) {
        retireHead(closure.segmentSize, closure.segmentLines)
        logger("Spool segment ${closure.sequence} delivered", logInfo)
    }
    else {
        state.spoolOffset = delivered
    }

    if (spoolPending()) {
        runIn(SPOOL_REPLAY_SECONDS, replaySpool)
    }
    else {
        // The spool is empty: say so now rather than at the next post or status interval
        publishStatus(true)
    }
}

/**
 *  reconcileSpool()
 *
 *  Make the state agree with the files present, which is what survives a crash or a restored backup.
 *  Listing files is slow, so this runs at startup and on save, never on the event path.
 **/
private void reconcileSpool() {
    Integer head = state.spoolHead ?: 0
    Integer tail = state.spoolTail ?: 0
    String prefix = spoolPrefix()

    Map<Integer,Long> found = [:]
    getHubFiles().each { file ->
        if (file.name.startsWith(prefix) && file.name.endsWith(".lp")) {
            String sequence = file.name.substring(prefix.length(), file.name.length() - 3)
            if (sequence.isInteger()) {
                found[sequence.toInteger()] = file.size.toLong()
            }
        }
    }

    if (found) {
        if (head == tail && found.keySet().max() < head) {
            found = [:] // Only damaged segments kept for inspection
        }
        else {
            if (head == 0 && tail == 0) {
                head = found.keySet().min() // State was lost: everything on disk is undelivered
            }
            tail = Math.max(tail, found.keySet().max() + 1)
        }
    }

    // A total that no longer matches the segments is estimated again
    if (head == tail) {
        state.spoolLines = 0
    }
    else if (head != (state.spoolHead ?: 0) || tail != (state.spoolTail ?: 0)) {
        state.remove("spoolLines")
    }

    // Files below the head are damaged segments, kept for inspection
    state.spoolHead = head
    state.spoolTail = tail
    state.spoolBytes = found.findAll { it.key >= head }.values().sum() ?: 0
    logger("Spool holds segments ${head} to ${tail - 1}", logDebug)
}

/**
 *  deleteSpool()
 *
 *  Remove every file belonging to this instance.
 **/
private void deleteSpool() {
    String prefix = spoolPrefix()
    getHubFiles().findAll { it.name.startsWith(prefix) }.each { deleteHubFile(it.name) }
}

/**
 *  spoolWatchdog()
 *
 *  A scheduling chain can break, for instance across a reboot. Nothing depends on that here: this restarts
 *  whichever side has work waiting.
 **/
void spoolWatchdog() {
    Long timeNow = now()
    if (state.replayPost && timeNow - state.replayPost >= 90000) {
        state.remove("replayPost")
    }
    // A post the hub holds for a long Retry-After is still alive, and a retry waits for the time the server asked for
    Long quietMs = state.postCount ? (RETRY_AFTER_MAX_SECONDS + 120) * 1000L : RETRY_MAX_SECONDS * 1000L
    Boolean retryWaiting = state.retryUntil && timeNow < state.retryUntil
    if (state.loggerQueue.size() && !retryWaiting && (!state.lastPost || timeNow - state.lastPost >= quietMs)) {
        writeQueuedDataToInfluxDb()
    }
    if (spoolPending()) {
        replaySpool()
    }

    if (state.holdManualUntil && timeNow >= state.holdManualUntil) {
        logger("Hold on posting has run for its time limit: resuming", logWarn)
        controlCommand("resumePosting")
    }
    if (state.stopManualUntil && timeNow >= state.stopManualUntil) {
        logger("Capture has been stopped for its time limit: resuming", logWarn)
        controlCommand("resumeCapture")
    }
    // The watchdog runs every 5 minutes too, so a strict test would skip every other run
    publishStatus(timeNow - (state.lastStatusTime ?: 0) >= STATUS_INTERVAL_MS - STATUS_SLACK_MS)
}

/**
 *  queueGapRecord()
 *
 *  Record in InfluxDB why data is missing, so a hole can be told from a quiet sensor.
 **/
private void queueGapRecord(String reason, Integer events) {
    String hubName = escapeStringForInfluxDB(location.name)
    String appName = escapeStringForInfluxDB(app.label)
    long timestamp = now() * 1000000L
    state.loggerQueue = state.loggerQueue + ["_loggerGap,hubName=${hubName},appName=${appName},reason=${reason} events=${events}i ${timestamp}".toString()]
}

/**
 *  Controls
 *
 *  Two independent controls. Hold keeps capturing and stops posting, so events spool and nothing is lost up
 *  to the spool's size limit. It needs the spool: failed posts are what trim the queue without one. Stop
 *  capture drops new events and leaves whatever is already queued or spooled to drain.
 *
 *  A control is on while any source asks for it: the child device or the switch lists.
 **/
private Boolean anySwitch(List devices, String value) {
    return devices ? devices.any { it.currentValue("switch", true) == value } : false
}

private Boolean controlsInUse() {
    return settings.prefControlDevice || holdWhenOn || holdWhenOff || stopCaptureWhenOn || stopCaptureWhenOff
}

private void refreshControls() {
    Boolean held = settings.prefSpoolEnabled && (state.holdManual || anySwitch(holdWhenOn, "on") || anySwitch(holdWhenOff, "off"))
    Boolean stopped = state.stopManual || anySwitch(stopCaptureWhenOn, "on") || anySwitch(stopCaptureWhenOff, "off")
    Boolean wasHeld = state.postingHeld ?: false
    Boolean wasStopped = state.captureStopped ?: false

    state.postingHeld = held
    state.captureStopped = stopped

    if (stopped != wasStopped) {
        logger(stopped ? "Capture stopped: new events are dropped" : "Capture resumed", logWarn)
        queueGapRecord(stopped ? "captureStopped" : "captureResumed", 0)
    }
    if (held != wasHeld) {
        logger(held ? "Posting held: events are kept until it resumes" : "Posting resumed", logWarn)
    }
    if ((wasHeld && !held) || (stopped != wasStopped && !held)) {
        runIn(1, writeQueuedDataToInfluxDb)
    }
    if (wasHeld && !held && spoolPending()) {
        runIn(SPOOL_REPLAY_SECONDS, replaySpool)
    }
    publishStatus(true)
}

/**
 *  controlSwitchHandler()
 *
 *  A switch in one of the control lists changed.
 **/
void controlSwitchHandler(evt) {
    refreshControls()
}

/**
 *  controlCommand()
 *
 *  Called by the child device.
 **/
void controlCommand(String command) {
    Long until = null
    Integer hours = settings.prefControlAutoResumeHours != null ? settings.prefControlAutoResumeHours : CONTROL_AUTO_RESUME_HOURS
    if (hours > 0) {
        until = now() + hours * 3600000L
    }

    switch (command) {
        case "holdPosting":
            if (!settings.prefSpoolEnabled) {
                logger("Hold needs the spool to be on: ignoring it", logWarn)
                break
            }
            state.holdManual = true
            state.holdManualUntil = until
            break
        case "resumePosting":
            state.remove("holdManual")
            state.remove("holdManualUntil")
            break
        case "stopCapture":
            state.stopManual = true
            state.stopManualUntil = until
            break
        case "resumeCapture":
            state.remove("stopManual")
            state.remove("stopManualUntil")
            break
        case "flushNow":
            clearRetry()
            if (!state.postingHeld) {
                runIn(1, writeQueuedDataToInfluxDb)
                if (spoolPending()) {
                    runIn(SPOOL_REPLAY_SECONDS, replaySpool)
                }
            }
            break
        default:
            logger("Unknown control command: ${command}", logWarn)
            break
    }
    refreshControls()
}

private String controlDni() {
    return "influxdb-logger-control-${app.id}"
}

private void syncControlDevice() {
    def child = getChildDevice(controlDni())
    if (settings.prefControlDevice && !child) {
        try {
            addChildDevice("nowhereville", CONTROL_DRIVER, controlDni(), [name: CONTROL_DRIVER, label: "${app.label} Control", isComponent: false])
        }
        catch (e) {
            logger("Could not create the control device, is the \"${CONTROL_DRIVER}\" driver installed? ${e}", logError)
        }
    }
    else if (!settings.prefControlDevice && child) {
        deleteChildDevice(controlDni())
    }
}

private String postingStatus() {
    if (state.postingHeld) {
        return "held"
    }
    if (state.retryUntil) {
        return "outage"
    }
    return spoolPending() ? "replaying" : "active"
}

/**
 *  spooledEvents()
 *
 *  Events waiting: those on disk, plus the queue while nothing is being posted. In normal running the
 *  queue is a batch on its way, and counting it would only make the attribute churn.
 **/
private Integer spooledEvents() {
    Integer waiting = Math.max(0, spoolLines() - (state.spoolOffset ?: 0))
    if (postingStatus() in ["held", "outage"]) {
        waiting += state.loggerQueue?.size() ?: 0
    }
    return waiting
}

/**
 *  oldestEventAge()
 *
 *  Minutes since the oldest event still to be delivered.
 **/
private Integer oldestEventAge() {
    List lines = spoolPending() ? readSegment(state.spoolHead ?: 0)?.lines : null
    Integer offset = state.spoolOffset ?: 0
    String oldest = lines && offset < lines.size() ? lines[offset] : (state.loggerQueue ? state.loggerQueue[0] : null)
    if (!oldest) {
        return 0
    }
    long oldestMs = oldest.tokenize(" ")[-1].toLong() / 1000000L
    long ageMs = now() - oldestMs
    return ageMs > 0 ? (int) (ageMs / 60000L) : 0
}

/**
 *  publishStatus()
 *
 *  Tell the child device. A status change goes at once, the counts at most every few minutes.
 **/
private void publishStatus(Boolean force = false) {
    if (!settings.prefControlDevice) {
        return
    }
    String posting = postingStatus()
    String capture = state.captureStopped ? "stopped" : "active"
    String key = "${posting}/${capture}"
    if (!force && key == state.lastStatus) {
        return
    }

    // Reporting must never undo the work it reports on: a throw here would roll back the caller's state
    try {
        def child = getChildDevice(controlDni())
        if (child) {
            state.lastStatus = key
            state.lastStatusTime = now()
            child.setStatus([
                posting: posting,
                capture: capture,
                spooledEvents: spooledEvents(),
                oldestEventAge: oldestEventAge(),
                droppedEvents: state.eventsDropped ?: 0,
                lastSuccess: state.lastSuccess ? new Date(state.lastSuccess).format("yyyy-MM-dd HH:mm:ss", location.timeZone) : "never"
            ])
        }
    }
    catch (e) {
        logger("Could not update the control device: ${e}", logWarn)
    }
}

/**
 *  renameVariable()
 *
 *  Handle renaming of hub variables
 **/
void renameVariable(String oldName, String newName) {
    logger("${app.label}: variable \"${oldName}\" renamed to \"${newName}\"", logInfo)

    // Check queue size variable
    if (settings?.prefQueueSizeVariable == oldName) {
        app.updateSetting("prefQueueSizeVariable", [type: "enum", value: newName])
        logger("Queue size available in variable ${newName}", logInfo)
    }

    // Check list of monitored variables
    List variableList = settings.variableList
    Integer index = variableList.indexOf(oldName)
    if (index >= 0) {
        // Update application settings
        variableList[index] = newName
        app.updateSetting("variableList", [type: "enum", value: variableList])

        // Update subscriptions
        logger("Subscribing to variable ${newName}", logInfo)
        subscribe(location, "variable:${newName}", "handleVariableEvent")
        unsubscribe(location, "variable:${oldName}", "handleVariableEvent")
    }
}

/**
 *  uriString()
 *
 *  Format the uri string.
 **/
private String uriString() {
    String uri

    if (settings?.prefDatabaseTls) {
        uri = "https://"
    }
    else {
        uri = "http://"
    }

    uri += settings.prefDatabaseHost
    if (settings?.prefDatabasePort) {
        uri += ":" + settings.prefDatabasePort
    }

    if (settings?.prefInfluxVer == "3") {
        uri += "/api/v3/write_lp?db=${settings.prefDatabaseName}"
    }
    else if (settings?.prefInfluxVer == "2") {
        uri += "/api/v2/write?org=${settings.prefOrg}&bucket=${settings.prefBucket}"
    }
    else {
        // Influx version 1
        uri += "/write?db=${settings.prefDatabaseName}"
    }

    return uri
}

/**
 *  setupDB()
 *
 *  Set up the database uri and header state variables.
 **/
private void setupDB() {
    def headers = [:]
    if (settings.prefAuthType == null || settings.prefAuthType == "basic") {
        if (settings.prefDatabaseUser && settings.prefDatabasePass) {
            String userpass = "${settings.prefDatabaseUser}:${settings.prefDatabasePass}"
            headers.put("Authorization", "Basic " + userpass.bytes.encodeBase64())
        }
    }
    else if (settings.prefAuthType == "token") {
        headers.put("Authorization", "Token ${settings.prefDatabaseToken}")
    }

    state.uri = uriString()
    state.headers = headers

    logger("InfluxDB URI: ${state.uri}", logInfo)
}

/**
 *  logger()
 *
 *  Wrapper function for logging.
 **/
private void logger(String msg, Integer level = logDebug) {
    Integer loggingLevel = settings.configLoggingLevelIDE != null ? settings.configLoggingLevelIDE.toInteger() : logWarn
    if (level > loggingLevel) {
        return
    }

    switch (level) {
        case logError:
            log.error msg
            break
        case logWarn:
            log.warn msg
            break
        case logInfo:
            log.info msg
            break
        case logDebug:
            log.debug msg
            break
    }
}

/**
 *  escapeStringForInfluxDB()
 *
 *  Escape values to InfluxDB.
 *
 *  If a tag key, tag value, or field key contains a space, comma, or an equals sign = it must
 *  be escaped using the backslash character \. Backslash characters do not need to be escaped.
 *  Commas and spaces will also need to be escaped for measurements, though equals signs = do not.
 *
 *  Further info: https://docs.influxdata.com/influxdb/v1.8/write_protocols/line_protocol_reference/
 **/
private String escapeStringForInfluxDB(String str) {
    if (str == null) {
        return 'null'
    }

    str = str.replaceAll(" ", "\\\\ ") // Escape spaces.
    str = str.replaceAll(",", "\\\\,") // Escape commas.
    str = str.replaceAll("=", "\\\\=") // Escape equal signs.
    str = str.replaceAll("\"", "\\\\\"") // Escape double quotes.

    return str
}
