const {kafka} = require('./client')

async function init() {
    const producer = kafka.producer();
    console.log('Connecting producer...');
    
    try {
        await producer.connect();
        console.log('Producer connected successfully')

        console.log('Sending message...');
        await producer.send({
            topic:'rider-updates',
            messages:[
                {partition:0, key:'location-update', value:JSON.stringify({name:"tony stark", loc:"SOUTH"})}
            ]
        })
        console.log('Message sent successfully');
        
    } catch (error) {
        console.log('Error:', error.message);
    } finally {
        console.log('Disconnecting producer...');
        await producer.disconnect()
    }
}

init().catch(console.error)
