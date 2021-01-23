using Newtonsoft.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace ContractPod.ServiceBus.Bus
{
    public class RabbitMQBus<T> : QueueBase, IServiceBus<T> where T : new()
    {
        //Call back delegate
        private Func<T, Task<bool>> consumeCallBack;

        //private variables
        private IModel channel;

        public ushort PreFetchCount { get; set; }
        public ushort PreFetchSize { get; set; }
        public string QueueName { get; set; }
        #region Constructor

        public RabbitMQBus()
        {
            
        }

        #endregion

        #region Interface Methods

        public void Publish(T emailMessage)
        {
            using (channel = Connection.CreateModel())
            {
                channel.QueueDeclare(QueueName, true, false, false, null);

                var message = JsonConvert.SerializeObject(emailMessage);
                var body = Encoding.UTF8.GetBytes(message);

                //channel.ConfirmSelect();         
                
                channel.BasicPublish("", QueueName, null, body);
                //channel.WaitForConfirmsOrDie(new TimeSpan(5000));
            }

        }

        public void Subscribe(Func<T, Task<bool>> action)
        {
            consumeCallBack = action;
            channel = Connection.CreateModel();

            channel.QueueDeclare(QueueName, true, false, false, null);
            channel.BasicQos(prefetchSize: PreFetchSize, prefetchCount: PreFetchCount, global: false);
            //var consumer = new EventingBasicConsumer(channel);
            var consumer = new AsyncEventingBasicConsumer(channel);

            consumer.Received += Consumer_ReceivedAsync;

            channel.BasicConsume(QueueName, false, consumer);            

        }

        #endregion

        #region Event Handlers
        private async Task Consumer_ReceivedAsync(object sender, BasicDeliverEventArgs @event)
        {
            var eventName = @event.RoutingKey;
            var message = Encoding.UTF8.GetString(@event.Body);

            try
            {
                var messageObj = JsonConvert.DeserializeObject<T>(message);

                var callBackTask = await consumeCallBack(messageObj);

                //Message consumed by client. Send ack here
                if (callBackTask)
                {
                    channel.BasicAck(deliveryTag: @event.DeliveryTag, multiple: true);
                }
                else
                {
                    channel.BasicNack(deliveryTag: @event.DeliveryTag, multiple: true, requeue: true);
                }
            }
            catch (Exception)
            {
                channel.BasicNack(deliveryTag: @event.DeliveryTag, multiple: true, requeue: true);
                throw;
            }
        }
        #endregion
    }
}

////////////////////////////////////////////////////////////

 public interface IServiceBus<T>
    {
         string QueueName { get; set; }
         ushort PreFetchCount { get; set; }
         ushort PreFetchSize { get; set; }
        void Publish(T emailMessage);
        void Subscribe(Func<T, Task<bool>> action);
    }

//////////////////////////////////////////////////////////////////

 public abstract class QueueBase : IDisposable
    {
        protected IConnection connection;

        protected ConnectionFactory factory;

        public static string HostName { get; set; }
        public static string UserName { get; set; }
        public static string Password { get; set; }
        public static ushort RequestedChannelMax { get; set; }

        private static IConnection _connection;
        private static readonly object _lock = new object();
             
        protected static IConnection Connection
        {
            get
            {
                if (_connection == null)
                {
                    lock (_lock)
                    {
                        if (_connection == null)
                        {
                            var factory = new ConnectionFactory()
                            {
                                HostName = HostName,
                                UserName = UserName,
                                Password = Password,
                                DispatchConsumersAsync = true,
                                RequestedChannelMax = RequestedChannelMax,
                                AutomaticRecoveryEnabled = true,

                            };

                            _connection = factory.CreateConnection();
                        }
                        
                    }
                }
                return _connection;

            }
        }       

        public void Dispose()
        {
            if (_connection != null )
            {

            }
         }
    }

///////////////////////////////////////////////////

serviceBus = new RabbitMQBus<SendMailDto>();
            RabbitMQBus<SendMailDto>.HostName = ConfigurationSettings.AppSettings["RabbitMQ:HostName"];
            RabbitMQBus<SendMailDto>.UserName = ConfigurationSettings.AppSettings["RabbitMQ:Username"];
            RabbitMQBus<SendMailDto>.Password = ConfigurationSettings.AppSettings["RabbitMQ:Password"];
            serviceBus.QueueName = ConfigurationSettings.AppSettings["RabbitMQ:EmailQueueName"];
            serviceBus.PreFetchCount = Convert.ToUInt16(ConfigurationSettings.AppSettings["RabbitMQ:EmailQueuePreFetchCount"]);
            serviceBus.PreFetchSize = Convert.ToUInt16(ConfigurationSettings.AppSettings["RabbitMQ:EmailQueuePreFetchSize"]);


                serviceBus.Publish(message);

////////////////////////////////////

 bus = new RabbitMQBus<SendMailDto>();

                RabbitMQBus<SendMailDto>.HostName = ConfigurationManager.AppSettings["HostName"];
                RabbitMQBus<SendMailDto>.UserName = ConfigurationManager.AppSettings["ServiceBusUserName"];
                RabbitMQBus<SendMailDto>.Password = ConfigurationManager.AppSettings["ServiceBusPassword"];
                bus.QueueName = ConfigurationManager.AppSettings["QueueName"];
                bus.PreFetchCount = Convert.ToUInt16(ConfigurationManager.AppSettings["PreFetchCount"]);
                bus.PreFetchSize = Convert.ToUInt16(ConfigurationManager.AppSettings["PreFetchSize"]);

                bus.Subscribe(ConsumeClient);
