const { kafka } = require('./client')

async function init() {
    const consumer = kafka.consumer({ groupId: 'user-1' })
    
    try {
        console.log('Connecting consumer...');
        await consumer.connect();
        console.log('Consumer connected successfully');

        console.log('Subscribing to topics...');
        await consumer.subscribe({
            topics: ['rider-updates'],
            fromBeginning: true,
        })
        console.log('Subscribed to rider-updates topic');

        console.log('Starting consumer...');
        await consumer.run({
            eachMessage: async ({topic, partition, message}) => {
                console.log(`[${topic}]: PART:${partition}: ${message.value.toString()}`)
            }
        })
        
    } catch (error) {
        console.error('Consumer error:', error);
    }
}

// Graceful shutdown
const errorTypes = ['unhandledRejection', 'uncaughtException']
const signalTraps = ['SIGTERM', 'SIGINT', 'SIGUSR2']

errorTypes.forEach(type => {
    process.on(type, async (e) => {
        try {
            console.log(`process.on ${type}`)
            console.error(e)
            process.exit(0)
        } catch (_) {
            process.exit(1)
        }
    })
})

signalTraps.forEach(type => {
    process.once(type, async () => {
        try {
            console.log(`process.on ${type}`)
            process.exit(0)
        } finally {
            process.kill(process.pid, type)
        }
    })
})

// Call the init function
init().catch(console.error)