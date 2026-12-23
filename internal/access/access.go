package access

type QueueState string //@name QueueState

const (
	QueueOpen   QueueState = "open"
	QueuePaused QueueState = "paused"
	QueueClosed QueueState = "closed"
)

type QueueRole string //@name QueueRole

const (
	RoleHost    QueueRole = "host"
	RoleManager QueueRole = "manager"
	RoleStaff   QueueRole = "staff"
)

type Permission string //@name Permission

const (
	QueueView           Permission = "queue.view"
	QueueUpdate         Permission = "queue.update"
	QueueDelete         Permission = "queue.delete"
	QueueManageMembers  Permission = "queue.manage_members"
	QueueManageChannels Permission = "queue.manage_channels"
	TicketOperate       Permission = "ticket.operate"
	TicketViewPhone     Permission = "ticket.view_phone"
	CounterManage       Permission = "counter.manage"
	TicketAnyCounter    Permission = "ticket.operate_any_counter"
	QueueViewHistory    Permission = "queue.view_history"
	InstanceManage      Permission = "instance.manage"
)
